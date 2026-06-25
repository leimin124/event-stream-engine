import logging

from statemachine import Event, State, StateMachine

from app.core.interfaces import Persistence

logger = logging.getLogger(__name__)


class OrderLifeCycleCheckViolationException(Exception):
    def __init__(self, order_rn: str, current_state: State, target_state_name: str):
        self.order_rn = order_rn
        self.current_state = current_state
        self.target_state_name = target_state_name
        super().__init__(
            f"FSM Transition Violation: Order {order_rn} cannot transition "
            f"from state '{current_state.name}' to '{target_state_name}'"
        )


class OrderLifeCycleCheck(StateMachine):
    order_pending = State("OrderPending", initial=True)
    order_accepted = State("OrderAccepted")
    order_rejected = State("OrderRejected", final=True)
    order_cancelled = State("OrderCancelled", final=True)
    order_settled = State("OrderSettled")
    order_refunded = State("OrderRefunded")
    order_stage_added = State("OrderStageAdded")

    # Transitions from OrderPending
    pending_to_rejected = Event(
        name="pending_to_rejected", transitions=order_pending.to(order_rejected)
    )

    pending_to_accepted = Event(
        name="pending_to_accepted", transitions=order_pending.to(order_accepted)
    )

    # Transitions from OrderAccepted
    accepted_to_cancelled = Event(
        name="accepted_to_cancelled", transitions=order_accepted.to(order_cancelled)
    )

    accepted_to_settled = Event(
        name="accepted_to_settled", transitions=order_accepted.to(order_settled)
    )

    accepted_to_refunded = Event(
        name="accepted_to_refunded", transitions=order_accepted.to(order_refunded)
    )

    accepted_to_stage_added = Event(
        name="accepted_to_stage_added", transitions=order_accepted.to(order_stage_added)
    )

    # Transitions from OrderStageAdded
    stage_added_to_cancelled = Event(
        name="stage_added_to_cancelled",
        transitions=order_stage_added.to(order_cancelled),
    )

    stage_added_to_settled = Event(
        name="stage_added_to_settled", transitions=order_stage_added.to(order_settled)
    )

    stage_added_to_refunded = Event(
        name="stage_added_to_refunded", transitions=order_stage_added.to(order_refunded)
    )

    # Transitions from OrderRefunded
    refunded_to_settled = Event(
        name="refunded_to_settled", transitions=order_refunded.to(order_settled)
    )

    # Transitions from OrderSettled
    settled_to_accepted = Event(
        name="settled_to_accepted", transitions=order_settled.to(order_accepted)
    )

    settled_to_stage_added = Event(
        name="settled_to_stage_added", transitions=order_settled.to(order_stage_added)
    )

    settled_to_cancelled = Event(
        name="settled_to_cancelled", transitions=order_settled.to(order_cancelled)
    )

    settled_to_refunded = Event(
        name="settled_to_refunded", transitions=order_settled.to(order_refunded)
    )

    def __init__(
        self, order_rn: str, persistence_model: Persistence, logger: logging.Logger
    ):
        super().__init__(model=persistence_model)
        self.order_rn = order_rn

        # Load state from database
        db_state = self.model.get_current_state(self.order_rn)
        if db_state:
            self.current_state = db_state
        else:
            self.current_state = self.order_pending

        self.logger = logger

    def set_state(self, state: State, event_timestamp: int) -> None:
        self.model.update_current_state(self.order_rn, state, event_timestamp)
        self.current_state = state

    def get_state(self) -> State:
        return self.current_state

    def validate_transition(self, transition_event: State) -> bool:
        for transition in self.current_state.transitions:
            if (
                transition.source.name == self.current_state.name
                and transition.target.name == transition_event.name
            ):
                self.logger.info(
                    f"Order RN: {self.order_rn} - Valid Transition from {self.current_state.name} to {transition_event.name}"
                )
                return True
        self.logger.info(
            f"Order RN: {self.order_rn} - Invalid Transition from {self.current_state.name} to {transition_event.name}"
        )
        return False


def get_state_map() -> dict[str, State]:
    state_map = {}
    for attr_name in dir(OrderLifeCycleCheck):
        if attr_name.startswith("_"):
            continue
        attr = getattr(OrderLifeCycleCheck, attr_name)
        if isinstance(attr, State):
            state_map[attr.name] = attr
    return state_map
