from __future__ import annotations

from pydantic import BaseModel


class RegisterAgentRequest(BaseModel):
    agent_id: str
    name: str


class UnregisterAgentRequest(BaseModel):
    agent_id: str


class AgentResponse(BaseModel):
    agent_id: str
    name: str


class HoldRequest(BaseModel):
    call_room: str
    agent1_id: str


class HoldResponse(BaseModel):
    session_id: str
    call_room: str
    state: str


class ConsultRequest(BaseModel):
    session_id: str
    agent2_id: str


class ConsultResponse(BaseModel):
    session_id: str
    consult_room: str
    agent1_token: str
    agent2_token: str
    state: str


class TransferRequest(BaseModel):
    session_id: str


class CompleteResponse(BaseModel):
    session_id: str
    call_room: str
    agent2_token: str
    state: str


class CancelResponse(BaseModel):
    session_id: str
    call_room: str
    agent1_token: str
    state: str


class SessionResponse(BaseModel):
    session_id: str
    call_room: str
    consult_room: str
    agent1_id: str
    agent2_id: str
    state: str


class PendingConsultResponse(BaseModel):
    session_id: str
    call_room: str
    consult_room: str
    agent1_id: str
    agent2_token: str


class EnqueueRequest(BaseModel):
    room_name: str
    ingress_id: str


class QueueActionRequest(BaseModel):
    entry_id: str


class QueueAcceptResponse(BaseModel):
    entry_id: str
    room_name: str
    token: str
