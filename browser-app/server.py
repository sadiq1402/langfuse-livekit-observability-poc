import asyncio
import json
import os
import uuid
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, FileResponse
from fastapi.staticfiles import StaticFiles
from fastapi import Request
from livekit.api import LiveKitAPI, AccessToken, VideoGrants, WebhookReceiver, TokenVerifier
from livekit.protocol.room import ListRoomsRequest, DeleteRoomRequest, ListParticipantsRequest, RoomParticipantIdentity
from livekit.protocol.egress import (
    RoomCompositeEgressRequest,
    EncodedFileOutput,
    EncodedFileType,
    ListEgressRequest,
    StopEgressRequest,
)
from livekit.protocol.sip import (
    CreateSIPParticipantRequest,
    ListSIPOutboundTrunkRequest,
)
from livekit.protocol.ingress import (
    CreateIngressRequest,
    DeleteIngressRequest,
    IngressAudioOptions,
    IngressInput,
)
import httpx
from pydantic import BaseModel

load_dotenv(os.path.join(os.path.dirname(__file__), '..', '.env'))

LIVEKIT_URL = os.getenv("LIVEKIT_URL", "wss://livekit-server-demo.axlrev.ai")
LIVEKIT_API_KEY = os.getenv("LIVEKIT_API_KEY", "").strip()
LIVEKIT_API_SECRET = os.getenv("LIVEKIT_API_SECRET", "").strip()

RECORDINGS_DIR = Path(os.path.dirname(__file__)) / "recordings"
RECORDINGS_DIR.mkdir(exist_ok=True)

HOLD_MUSIC_URL = os.getenv(
    "HOLD_MUSIC_URL",
    "https://angeltel-bgauss.s3.us-east-1.amazonaws.com/hold-music-loop.mp3",
)

ORCHESTRATOR_URL = os.getenv("ORCHESTRATOR_URL", "http://localhost:8100")

app = FastAPI()
webhook_receiver = WebhookReceiver(TokenVerifier(LIVEKIT_API_KEY, LIVEKIT_API_SECRET))

_browser_clients: list[WebSocket] = []
_pending_inbound: dict[str, asyncio.Task] = {}
AI_AGENT_WAIT_SECONDS = 5


def _is_known_participant(identity: str) -> bool:
    return (
        identity.startswith("sip_")
        or identity.startswith("sip-caller-")
        or identity.startswith("browser-")
        or identity.startswith("agent-")
        or identity.startswith("hold-music")
    )


async def _enqueue_after_delay(room_name: str) -> None:
    await asyncio.sleep(AI_AGENT_WAIT_SECONDS)
    _pending_inbound.pop(room_name, None)
    print(f"[QUEUE] No AI agent joined {room_name} — enqueueing to human agents")
    lk = LiveKitAPI(LIVEKIT_URL, LIVEKIT_API_KEY, LIVEKIT_API_SECRET)
    try:
        ingress = await lk.ingress.create_ingress(
            CreateIngressRequest(
                input_type=IngressInput.URL_INPUT,
                url=HOLD_MUSIC_URL,
                name=f"hold-music-{room_name}",
                room_name=room_name,
                participant_identity=f"hold-music-{uuid.uuid4().hex[:8]}",
                participant_name="Hold Music",
                audio=IngressAudioOptions(),
            )
        )
        print(f"[QUEUE] Hold music started: {ingress.ingress_id}")
    finally:
        await lk.aclose()
    try:
        async with httpx.AsyncClient() as client:
            await client.post(
                f"{ORCHESTRATOR_URL}/api/queue/enqueue",
                json={"room_name": room_name, "ingress_id": ingress.ingress_id},
                timeout=5.0,
            )
        print(f"[QUEUE] Enqueued room {room_name}")
    except Exception as e:
        print(f"[QUEUE] Enqueue failed: {e}")
        await _notify_browsers({
            "type": "new_room",
            "room": room_name,
            "participants": 1,
        })


@app.post("/webhooks")
async def livekit_webhook(request: Request):
    body = await request.body()
    auth_header = request.headers.get("Authorization", "")
    event = webhook_receiver.receive(body.decode(), auth_header)
    print(f"\n{'='*60}")
    print(f"[WEBHOOK] {event.event}")
    print(f"{'='*60}")
    print(body.decode())
    print(f"{'='*60}\n")

    room_name = event.room.name if event.room else ""
    is_sip_room = room_name.startswith("sip-inbound") or room_name.startswith("sip-outbound")

    if is_sip_room and event.event == "participant_joined":
        identity = event.participant.identity if event.participant else ""
        kind = getattr(event.participant, "kind", 0)
        is_sip = identity.startswith("sip_") or identity.startswith("sip-caller-")
        is_ai_agent = kind == 4

        if is_sip and room_name.startswith("sip-inbound") and room_name not in _pending_inbound:
            print(f"[QUEUE] SIP caller joined {room_name} — waiting {AI_AGENT_WAIT_SECONDS}s for AI agent")
            _pending_inbound[room_name] = asyncio.create_task(_enqueue_after_delay(room_name))

        if is_ai_agent and room_name in _pending_inbound:
            print(f"[QUEUE] AI agent joined {room_name} — cancelling direct queue")
            task = _pending_inbound.pop(room_name)
            task.cancel()

    if is_sip_room and event.event == "participant_left":
        identity = event.participant.identity if event.participant else ""
        is_ai_agent = getattr(event.participant, "kind", 0) == 4
        num_participants = event.room.num_participants if event.room else 0

        if is_ai_agent and num_participants > 0:
            lk = LiveKitAPI(LIVEKIT_URL, LIVEKIT_API_KEY, LIVEKIT_API_SECRET)
            try:
                ingress = await lk.ingress.create_ingress(
                    CreateIngressRequest(
                        input_type=IngressInput.URL_INPUT,
                        url=HOLD_MUSIC_URL,
                        name=f"hold-music-{room_name}",
                        room_name=room_name,
                        participant_identity=f"hold-music-{uuid.uuid4().hex[:8]}",
                        participant_name="Hold Music",
                        audio=IngressAudioOptions(),
                    )
                )
                print(f"[QUEUE] Hold music started: {ingress.ingress_id}")
            finally:
                await lk.aclose()
            try:
                async with httpx.AsyncClient() as client:
                    await client.post(
                        f"{ORCHESTRATOR_URL}/api/queue/enqueue",
                        json={"room_name": room_name, "ingress_id": ingress.ingress_id},
                        timeout=5.0,
                    )
                print(f"[QUEUE] Enqueued room {room_name}")
            except Exception as e:
                print(f"[QUEUE] Enqueue failed: {e}")
                await _notify_browsers({
                    "type": "new_room",
                    "room": room_name,
                    "participants": num_participants,
                })
        elif identity and not _is_known_participant(identity) and not is_ai_agent:
            num_participants = event.room.num_participants if event.room else 0
            if num_participants > 0:
                await _notify_browsers({
                    "type": "new_room",
                    "room": room_name,
                    "participants": num_participants,
                })

        is_sip = (
            identity.startswith("sip_")
            or identity.startswith("sip-caller-")
        )
        if is_sip and room_name in _pending_inbound:
            task = _pending_inbound.pop(room_name)
            task.cancel()
            print(f"[QUEUE] SIP caller left {room_name} before queue — cancelled pending")
        if is_sip and num_participants <= 1:
            try:
                async with httpx.AsyncClient() as client:
                    await client.post(
                        f"{ORCHESTRATOR_URL}/api/queue/cancel",
                        params={"room_name": room_name},
                        timeout=5.0,
                    )
                print(f"[QUEUE] Cancelled queue for {room_name} (SIP caller left)")
            except Exception as e:
                print(f"[QUEUE] Cancel failed: {e}")

    return {"ok": True}


async def _notify_browsers(message: dict) -> None:
    dead = []
    for ws in _browser_clients:
        try:
            await ws.send_json(message)
        except Exception:
            dead.append(ws)
    for ws in dead:
        _browser_clients.remove(ws)


@app.get("/api/token")
async def get_token(room: str, identity: str = "browser-agent"):
    token = (
        AccessToken(LIVEKIT_API_KEY, LIVEKIT_API_SECRET)
        .with_identity(identity)
        .with_name("Browser Agent")
        .with_grants(VideoGrants(
            room_join=True,
            room=room,
            can_publish=True,
            can_subscribe=True,
        ))
    )
    return {"token": token.to_jwt(), "url": LIVEKIT_URL}


@app.post("/api/remove-ai-agent")
async def remove_ai_agent(room: str):
    api = LiveKitAPI(LIVEKIT_URL, LIVEKIT_API_KEY, LIVEKIT_API_SECRET)
    try:
        resp = await api.room.list_participants(ListParticipantsRequest(room=room))
        removed = []
        for p in resp.participants:
            is_sip = p.identity.startswith("sip_") or p.identity.startswith("sip-caller-")
            is_browser = p.identity.startswith("browser-") or p.identity.startswith("agent-")
            is_hold_music = p.identity.startswith("hold-music")
            if not is_sip and not is_browser and not is_hold_music:
                await api.room.remove_participant(RoomParticipantIdentity(room=room, identity=p.identity))
                removed.append(p.identity)
        return {"ok": True, "removed": removed}
    finally:
        await api.aclose()


@app.websocket("/ws/rooms")
async def room_watcher(websocket: WebSocket):
    await websocket.accept()
    _browser_clients.append(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        if websocket in _browser_clients:
            _browser_clients.remove(websocket)


@app.post("/api/hangup")
async def hangup_room(room: str):
    api = LiveKitAPI(LIVEKIT_URL, LIVEKIT_API_KEY, LIVEKIT_API_SECRET)
    try:
        await api.room.delete_room(DeleteRoomRequest(room=room))
        return {"ok": True}
    finally:
        await api.aclose()


@app.post("/api/egress/start")
async def start_recording(room: str):
    api = LiveKitAPI(LIVEKIT_URL, LIVEKIT_API_KEY, LIVEKIT_API_SECRET)
    try:
        filepath = f"/out/{room}.mp4"
        result = await api.egress.start_room_composite_egress(
            RoomCompositeEgressRequest(
                room_name=room,
                audio_only=True,
                file=EncodedFileOutput(
                    file_type=EncodedFileType.MP4,
                    filepath=filepath,
                ),
            )
        )
        return {
            "egress_id": result.egress_id,
            "status": result.status,
            "filepath": filepath,
        }
    except Exception as e:
        return {"error": str(e)}
    finally:
        await api.aclose()


@app.post("/api/egress/stop")
async def stop_recording(egress_id: str):
    api = LiveKitAPI(LIVEKIT_URL, LIVEKIT_API_KEY, LIVEKIT_API_SECRET)
    try:
        result = await api.egress.stop_egress(StopEgressRequest(egress_id=egress_id))
        return {"egress_id": result.egress_id, "status": result.status}
    except Exception as e:
        return {"error": str(e)}
    finally:
        await api.aclose()


@app.get("/api/egress/list")
async def list_egress(room: str = ""):
    api = LiveKitAPI(LIVEKIT_URL, LIVEKIT_API_KEY, LIVEKIT_API_SECRET)
    try:
        req = ListEgressRequest(room_name=room) if room else ListEgressRequest()
        result = await api.egress.list_egress(req)
        items = []
        for e in result.items:
            file_results = []
            if e.file_results:
                for f in e.file_results:
                    file_results.append({
                        "filename": f.filename,
                        "duration": f.duration / 1e9 if f.duration else 0,
                        "size": f.size,
                        "location": f.location,
                    })
            if e.file and hasattr(e.file, 'filename') and e.file.filename:
                file_results.append({
                    "filename": e.file.filename,
                    "duration": 0,
                    "size": 0,
                    "location": e.file.filename,
                })
            items.append({
                "egress_id": e.egress_id,
                "room_name": e.room_name,
                "status": e.status,
                "file_results": file_results,
            })
        return {"items": items}
    finally:
        await api.aclose()


@app.get("/api/recordings")
async def list_recordings():
    files = []
    for f in sorted(RECORDINGS_DIR.iterdir(), key=lambda p: p.stat().st_mtime, reverse=True):
        if f.suffix in ('.mp4', '.ogg', '.mp3'):
            files.append({
                "name": f.name,
                "size": f.stat().st_size,
                "modified": f.stat().st_mtime,
            })
    return {"files": files}


@app.get("/api/recordings/{filename}")
async def download_recording(filename: str):
    filepath = RECORDINGS_DIR / filename
    if not filepath.exists() or not filepath.is_relative_to(RECORDINGS_DIR):
        return {"error": "not found"}
    return FileResponse(filepath, media_type="audio/mp4", filename=filename)


@app.post("/api/ingress/start")
async def start_hold_music(room: str):
    api = LiveKitAPI(LIVEKIT_URL, LIVEKIT_API_KEY, LIVEKIT_API_SECRET)
    try:
        result = await api.ingress.create_ingress(
            CreateIngressRequest(
                input_type=IngressInput.URL_INPUT,
                url=HOLD_MUSIC_URL,
                name=f"hold-music-{room}",
                room_name=room,
                participant_identity=f"hold-music-{uuid.uuid4().hex[:8]}",
                participant_name="Hold Music",
                audio=IngressAudioOptions(),
            )
        )
        print(f"[INGRESS] id={result.ingress_id} state={result.state} name={result.name}")
        return {
            "ok": True,
            "ingress_id": result.ingress_id,
        }
    except Exception as e:
        import traceback
        traceback.print_exc()
        return {"ok": False, "error": str(e)}
    finally:
        await api.aclose()


@app.post("/api/ingress/stop")
async def stop_hold_music(ingress_id: str):
    api = LiveKitAPI(LIVEKIT_URL, LIVEKIT_API_KEY, LIVEKIT_API_SECRET)
    try:
        await api.ingress.delete_ingress(
            DeleteIngressRequest(ingress_id=ingress_id)
        )
        return {"ok": True}
    except Exception as e:
        return {"error": str(e)}
    finally:
        await api.aclose()


class LiveHandoffRequest(BaseModel):
    room: str
    trunk_id: str
    to_number: str
    name: str = "External"


@app.post("/api/live-handoff")
async def live_handoff(req: LiveHandoffRequest):
    api = LiveKitAPI(LIVEKIT_URL, LIVEKIT_API_KEY, LIVEKIT_API_SECRET)
    try:
        result = await api.sip.create_sip_participant(
            CreateSIPParticipantRequest(
                sip_trunk_id=req.trunk_id,
                sip_call_to=req.to_number,
                room_name=req.room,
                participant_identity=f"sip-handoff-{req.to_number.replace('+', '')}",
                participant_name=req.name,
                play_dialtone=True,
            )
        )
        return {
            "ok": True,
            "room": req.room,
            "to": req.to_number,
            "participant_id": result.participant_id if hasattr(result, "participant_id") else str(result),
        }
    except Exception as e:
        return {"ok": False, "error": str(e)}
    finally:
        await api.aclose()


class OutboundCallRequest(BaseModel):
    trunk_id: str
    to_number: str
    customer_name: str = "Customer"
    vehicle: str = ""
    delivery_date: str = ""


@app.post("/api/outbound-call")
async def outbound_call(req: OutboundCallRequest):
    api = LiveKitAPI(LIVEKIT_URL, LIVEKIT_API_KEY, LIVEKIT_API_SECRET)
    try:
        now = datetime.now(timezone.utc)
        hour = now.hour
        time_of_day = "morning" if hour < 12 else "afternoon" if hour < 17 else "evening"

        room_name = f"sip-outbound-{req.to_number.replace('+', '')}_{uuid.uuid4().hex[:8]}"

        metadata = json.dumps({
            "name": req.customer_name,
            "vehicle": req.vehicle,
            "delivery_date": req.delivery_date,
            "current_date": now.strftime("%Y-%m-%d"),
            "current_time": now.strftime("%H:%M"),
            "time": time_of_day,
        })

        result = await api.sip.create_sip_participant(
            CreateSIPParticipantRequest(
                sip_trunk_id=req.trunk_id,
                sip_call_to=req.to_number,
                room_name=room_name,
                participant_identity=f"sip-caller-{req.to_number}",
                participant_name=req.customer_name,
                participant_metadata=metadata,
                play_dialtone=True,
                wait_until_answered=True,
            )
        )
        return {
            "ok": True,
            "room": room_name,
            "to": req.to_number,
            "customer": req.customer_name,
            "sip_participant_id": result.participant_id if hasattr(result, 'participant_id') else str(result),
        }
    except Exception as e:
        return {"ok": False, "error": str(e)}
    finally:
        await api.aclose()


@app.get("/api/outbound-trunks")
async def list_outbound_trunks():
    api = LiveKitAPI(LIVEKIT_URL, LIVEKIT_API_KEY, LIVEKIT_API_SECRET)
    try:
        trunks = await api.sip.list_sip_outbound_trunk(ListSIPOutboundTrunkRequest())
        return {
            "trunks": [
                {
                    "id": t.sip_trunk_id,
                    "name": t.name,
                    "address": t.address,
                    "numbers": list(t.numbers),
                }
                for t in trunks.items
            ]
        }
    finally:
        await api.aclose()


@app.get("/")
async def index():
    with open(os.path.join(os.path.dirname(__file__), "index.html")) as f:
        return HTMLResponse(f.read())
