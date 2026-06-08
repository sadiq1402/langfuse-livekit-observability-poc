from __future__ import annotations

import os

from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

from orchestrator.models import (
    AgentResponse,
    CancelResponse,
    CompleteResponse,
    ConsultRequest,
    ConsultResponse,
    EnqueueRequest,
    HoldRequest,
    HoldResponse,
    PendingConsultResponse,
    QueueAcceptResponse,
    QueueActionRequest,
    RegisterAgentRequest,
    SessionResponse,
    TransferRequest,
    UnregisterAgentRequest,
)
from warm_transfer import AgentRegistry, LiveKitRoomOps, TransferManager, TransferQueue
from warm_transfer.state import TransferState

load_dotenv(os.path.join(os.path.dirname(__file__), '..', '.env'))

LIVEKIT_URL = os.getenv("LIVEKIT_URL", "wss://livekit-server-demo.axlrev.ai")
LIVEKIT_API_KEY = os.getenv("LIVEKIT_API_KEY", "").strip()
LIVEKIT_API_SECRET = os.getenv("LIVEKIT_API_SECRET", "").strip()
HOLD_MUSIC_URL = os.getenv(
    "HOLD_MUSIC_URL",
    "https://angeltel-bgauss.s3.us-east-1.amazonaws.com/hold-music-loop.mp3",
)

room_ops = LiveKitRoomOps(LIVEKIT_URL, LIVEKIT_API_KEY, LIVEKIT_API_SECRET, HOLD_MUSIC_URL)
manager = TransferManager(room_ops)
registry = AgentRegistry()

_agent_sockets: dict[str, list[WebSocket]] = {}


async def notify_agent(agent_id: str, message: dict) -> None:
    dead = []
    for ws in _agent_sockets.get(agent_id, []):
        try:
            await ws.send_json(message)
        except Exception:
            dead.append(ws)
    for ws in dead:
        _agent_sockets[agent_id].remove(ws)


transfer_queue = TransferQueue(
    registry=registry,
    room_ops=room_ops,
    agent_sockets=_agent_sockets,
    notify_fn=notify_agent,
)

app = FastAPI(title="Warm Transfer Orchestrator")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/api/agents")
async def list_agents() -> list[AgentResponse]:
    agents = registry.list_available()
    return [AgentResponse(agent_id=a.agent_id, name=a.name) for a in agents]


@app.post("/api/agents/register")
async def register_agent(req: RegisterAgentRequest) -> AgentResponse:
    agent = registry.register(req.agent_id, req.name)
    return AgentResponse(agent_id=agent.agent_id, name=agent.name)


@app.post("/api/agents/unregister")
async def unregister_agent(req: UnregisterAgentRequest) -> dict:
    registry.unregister(req.agent_id)
    return {"ok": True}


@app.post("/api/transfer/hold")
async def transfer_hold(req: HoldRequest) -> HoldResponse:
    result = await manager.initiate_hold(req.call_room, req.agent1_id)
    return HoldResponse(
        session_id=result.session_id,
        call_room=result.call_room,
        state=result.state,
    )


@app.post("/api/transfer/consult")
async def transfer_consult(req: ConsultRequest) -> ConsultResponse:
    result = await manager.start_consult(req.session_id, req.agent2_id)
    session = manager.get_session(req.session_id)
    await notify_agent(req.agent2_id, {
        "type": "consult_invite",
        "session_id": result.session_id,
        "consult_room": result.consult_room,
        "call_room": session.call_room,
        "agent1_id": session.agent1_id,
        "agent2_token": result.agent2_token,
    })
    return ConsultResponse(
        session_id=result.session_id,
        consult_room=result.consult_room,
        agent1_token=result.agent1_token,
        agent2_token=result.agent2_token,
        state=result.state,
    )


@app.post("/api/transfer/complete")
async def transfer_complete(req: TransferRequest) -> CompleteResponse:
    session = manager.get_session(req.session_id)
    agent2_id = session.agent2_id
    result = await manager.complete_transfer(req.session_id)
    await notify_agent(agent2_id, {
        "type": "transfer_complete",
        "session_id": result.session_id,
        "call_room": result.call_room,
        "agent2_token": result.agent2_token,
    })
    return CompleteResponse(
        session_id=result.session_id,
        call_room=result.call_room,
        agent2_token=result.agent2_token,
        state=result.state,
    )


@app.post("/api/transfer/cancel")
async def transfer_cancel(req: TransferRequest) -> CancelResponse:
    result = await manager.cancel(req.session_id)
    return CancelResponse(
        session_id=result.session_id,
        call_room=result.call_room,
        agent1_token=result.agent1_token,
        state=result.state,
    )


@app.get("/api/transfer/status")
async def transfer_status(session_id: str) -> SessionResponse:
    session = manager.get_session(session_id)
    return SessionResponse(
        session_id=session.session_id,
        call_room=session.call_room,
        consult_room=session.consult_room,
        agent1_id=session.agent1_id,
        agent2_id=session.agent2_id,
        state=session.state.value,
    )


@app.get("/api/transfer/pending")
async def transfer_pending(agent_id: str) -> PendingConsultResponse | None:
    for session in manager.list_sessions():
        if session.agent2_id == agent_id and session.state == TransferState.CONSULTING:
            token = room_ops.generate_token(session.consult_room, agent_id, agent_id)
            return PendingConsultResponse(
                session_id=session.session_id,
                call_room=session.call_room,
                consult_room=session.consult_room,
                agent1_id=session.agent1_id,
                agent2_token=token,
            )
    return None


@app.post("/api/queue/enqueue")
async def queue_enqueue(req: EnqueueRequest) -> dict:
    entry = await transfer_queue.enqueue(req.room_name, req.ingress_id)
    return {"entry_id": entry.entry_id, "candidates": len(entry.candidates)}


@app.post("/api/queue/accept")
async def queue_accept(req: QueueActionRequest) -> QueueAcceptResponse:
    entry = transfer_queue.get_entry(req.entry_id)
    if not entry or entry.current_index >= len(entry.candidates):
        raise HTTPException(status_code=404, detail="Queue entry not found")
    agent_id = entry.candidates[entry.current_index]
    result = await transfer_queue.accept(req.entry_id, agent_id)
    await notify_agent(agent_id, {
        "type": "queue_accepted",
        "entry_id": req.entry_id,
        "room_name": result["room_name"],
        "token": result["token"],
    })
    return QueueAcceptResponse(
        entry_id=req.entry_id,
        room_name=result["room_name"],
        token=result["token"],
    )


@app.post("/api/queue/decline")
async def queue_decline(req: QueueActionRequest) -> dict:
    entry = transfer_queue.get_entry(req.entry_id)
    if not entry or entry.current_index >= len(entry.candidates):
        return {"ok": True}
    agent_id = entry.candidates[entry.current_index]
    await transfer_queue.decline(req.entry_id, agent_id)
    return {"ok": True}


@app.post("/api/queue/cancel")
async def queue_cancel(room_name: str) -> dict:
    eid = transfer_queue.cancel_by_room(room_name)
    return {"ok": True, "entry_id": eid}


@app.websocket("/ws/agent/{agent_id}")
async def agent_ws(websocket: WebSocket, agent_id: str):
    await websocket.accept()
    _agent_sockets.setdefault(agent_id, []).append(websocket)
    if not registry.is_available(agent_id):
        parts = agent_id.split("-")
        name = parts[1] if len(parts) > 1 else agent_id
        registry.register(agent_id, name)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        subs = _agent_sockets.get(agent_id, [])
        if websocket in subs:
            subs.remove(websocket)
        if not _agent_sockets.get(agent_id):
            registry.unregister(agent_id)
