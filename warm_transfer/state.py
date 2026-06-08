from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum


class TransferState(Enum):
    HOLDING = "HOLDING"
    CONSULTING = "CONSULTING"
    TRANSFERRING = "TRANSFERRING"
    COMPLETED = "COMPLETED"
    CANCELLED = "CANCELLED"


VALID_TRANSITIONS: dict[TransferState, set[TransferState]] = {
    TransferState.HOLDING: {TransferState.CONSULTING, TransferState.CANCELLED},
    TransferState.CONSULTING: {TransferState.TRANSFERRING, TransferState.CANCELLED},
    TransferState.TRANSFERRING: {TransferState.COMPLETED, TransferState.CANCELLED},
    TransferState.COMPLETED: set(),
    TransferState.CANCELLED: set(),
}


class InvalidTransition(Exception):
    pass


@dataclass
class TransferSession:
    call_room: str
    agent1_id: str
    session_id: str = field(default_factory=lambda: f"tx-{uuid.uuid4().hex[:8]}")
    agent2_id: str = ""
    state: TransferState = TransferState.HOLDING
    ingress_id: str = ""
    created_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

    @property
    def consult_room(self) -> str:
        return f"consult:{self.session_id}"

    def transition_to(self, new_state: TransferState) -> None:
        allowed = VALID_TRANSITIONS.get(self.state, set())
        if new_state not in allowed:
            raise InvalidTransition(
                f"Cannot transition from {self.state.value} to {new_state.value}"
            )
        self.state = new_state
