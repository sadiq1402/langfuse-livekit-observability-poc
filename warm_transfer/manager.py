from __future__ import annotations

from dataclasses import dataclass

from warm_transfer.room_ops import LiveKitRoomOps
from warm_transfer.state import TransferSession, TransferState


@dataclass
class HoldResult:
    session_id: str
    call_room: str
    state: str


@dataclass
class ConsultResult:
    session_id: str
    consult_room: str
    agent1_token: str
    agent2_token: str
    state: str


@dataclass
class CompleteResult:
    session_id: str
    call_room: str
    agent2_token: str
    state: str


@dataclass
class CancelResult:
    session_id: str
    call_room: str
    agent1_token: str
    state: str


class SessionNotFound(Exception):
    pass


class TransferManager:
    def __init__(self, room_ops: LiveKitRoomOps) -> None:
        self._room_ops = room_ops
        self._sessions: dict[str, TransferSession] = {}

    async def initiate_hold(self, call_room: str, agent1_id: str) -> HoldResult:
        session = TransferSession(call_room=call_room, agent1_id=agent1_id)
        await self._room_ops.remove_participant(call_room, agent1_id)
        ingress_id = await self._room_ops.start_ingress(call_room)
        session.ingress_id = ingress_id
        self._sessions[session.session_id] = session
        return HoldResult(
            session_id=session.session_id,
            call_room=call_room,
            state=session.state.value,
        )

    async def start_consult(self, session_id: str, agent2_id: str) -> ConsultResult:
        session = self._get_session(session_id)
        session.transition_to(TransferState.CONSULTING)
        session.agent2_id = agent2_id
        await self._room_ops.create_room(session.consult_room)
        agent1_token = self._room_ops.generate_token(
            session.consult_room, session.agent1_id, session.agent1_id,
        )
        agent2_token = self._room_ops.generate_token(
            session.consult_room, agent2_id, agent2_id,
        )
        return ConsultResult(
            session_id=session_id,
            consult_room=session.consult_room,
            agent1_token=agent1_token,
            agent2_token=agent2_token,
            state=session.state.value,
        )

    async def complete_transfer(self, session_id: str) -> CompleteResult:
        session = self._get_session(session_id)
        session.transition_to(TransferState.TRANSFERRING)
        if session.ingress_id:
            await self._room_ops.stop_ingress(session.ingress_id)
            session.ingress_id = ""
        agent2_token = self._room_ops.generate_token(
            session.call_room, session.agent2_id, session.agent2_id,
        )
        try:
            await self._room_ops.delete_room(session.consult_room)
        except Exception:
            pass
        session.transition_to(TransferState.COMPLETED)
        return CompleteResult(
            session_id=session_id,
            call_room=session.call_room,
            agent2_token=agent2_token,
            state=session.state.value,
        )

    async def cancel(self, session_id: str) -> CancelResult:
        session = self._get_session(session_id)
        session.transition_to(TransferState.CANCELLED)
        if session.ingress_id:
            await self._room_ops.stop_ingress(session.ingress_id)
            session.ingress_id = ""
        agent1_token = self._room_ops.generate_token(
            session.call_room, session.agent1_id, session.agent1_id,
        )
        try:
            await self._room_ops.delete_room(session.consult_room)
        except Exception:
            pass
        return CancelResult(
            session_id=session_id,
            call_room=session.call_room,
            agent1_token=agent1_token,
            state=session.state.value,
        )

    def get_session(self, session_id: str) -> TransferSession:
        return self._get_session(session_id)

    def list_sessions(self) -> list[TransferSession]:
        return list(self._sessions.values())

    def _get_session(self, session_id: str) -> TransferSession:
        session = self._sessions.get(session_id)
        if session is None:
            raise SessionNotFound(f"Transfer session {session_id} not found")
        return session
