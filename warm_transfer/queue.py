from __future__ import annotations

import asyncio
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Callable, Awaitable

from warm_transfer.registry import AgentRegistry
from warm_transfer.room_ops import LiveKitRoomOps


OFFER_TIMEOUT_SECONDS = 30


@dataclass
class QueueEntry:
    room_name: str
    ingress_id: str
    entry_id: str = field(default_factory=lambda: f"q-{uuid.uuid4().hex[:8]}")
    candidates: list[str] = field(default_factory=list)
    current_index: int = 0
    offer_expires_at: float = 0.0
    created_at: float = field(default_factory=time.time)


class TransferQueue:
    def __init__(
        self,
        registry: AgentRegistry,
        room_ops: LiveKitRoomOps,
        agent_sockets: dict[str, list[Any]],
        notify_fn: Callable[[str, dict], Awaitable[None]],
    ) -> None:
        self._registry = registry
        self._room_ops = room_ops
        self._agent_sockets = agent_sockets
        self._notify = notify_fn
        self._entries: dict[str, QueueEntry] = {}
        self._timers: dict[str, asyncio.Task] = {}

    async def enqueue(self, room_name: str, ingress_id: str) -> QueueEntry:
        entry = QueueEntry(room_name=room_name, ingress_id=ingress_id)
        agents = self._registry.list_available()
        entry.candidates = [
            a.agent_id for a in agents
            if self._agent_sockets.get(a.agent_id)
        ]
        self._entries[entry.entry_id] = entry
        await self._offer_current(entry)
        return entry

    async def _offer_current(self, entry: QueueEntry) -> None:
        while entry.current_index < len(entry.candidates):
            agent_id = entry.candidates[entry.current_index]
            if not self._agent_sockets.get(agent_id):
                entry.current_index += 1
                continue
            entry.offer_expires_at = time.time() + OFFER_TIMEOUT_SECONDS
            await self._notify(agent_id, {
                "type": "queue_offer",
                "entry_id": entry.entry_id,
                "room_name": entry.room_name,
            })
            self._schedule_timeout(entry.entry_id)
            return
        await self._loop_restart(entry)

    async def _loop_restart(self, entry: QueueEntry) -> None:
        agents = self._registry.list_available()
        entry.candidates = [
            a.agent_id for a in agents
            if self._agent_sockets.get(a.agent_id)
        ]
        entry.current_index = 0
        if entry.candidates:
            await self._offer_current(entry)
        else:
            self._schedule_timeout(entry.entry_id)

    def _schedule_timeout(self, entry_id: str) -> None:
        old = self._timers.pop(entry_id, None)
        if old and not old.done():
            old.cancel()
        self._timers[entry_id] = asyncio.create_task(
            self._timeout_handler(entry_id)
        )

    async def _timeout_handler(self, entry_id: str) -> None:
        await asyncio.sleep(OFFER_TIMEOUT_SECONDS)
        entry = self._entries.get(entry_id)
        if not entry:
            return
        old_agent = (
            entry.candidates[entry.current_index]
            if entry.current_index < len(entry.candidates)
            else None
        )
        if old_agent:
            await self._notify(old_agent, {
                "type": "queue_offer_expired",
                "entry_id": entry_id,
            })
        entry.current_index += 1
        await self._offer_current(entry)

    async def accept(self, entry_id: str, agent_id: str) -> dict:
        entry = self._entries.get(entry_id)
        if not entry:
            raise ValueError(f"Queue entry {entry_id} not found")
        expected = (
            entry.candidates[entry.current_index]
            if entry.current_index < len(entry.candidates)
            else None
        )
        if expected != agent_id:
            raise ValueError("Not the current offeree")
        timer = self._timers.pop(entry_id, None)
        if timer and not timer.done():
            timer.cancel()
        if entry.ingress_id:
            await self._room_ops.stop_ingress(entry.ingress_id)
        token = self._room_ops.generate_token(
            entry.room_name, agent_id, agent_id,
        )
        del self._entries[entry_id]
        return {"room_name": entry.room_name, "token": token}

    async def decline(self, entry_id: str, agent_id: str) -> None:
        entry = self._entries.get(entry_id)
        if not entry:
            return
        expected = (
            entry.candidates[entry.current_index]
            if entry.current_index < len(entry.candidates)
            else None
        )
        if expected != agent_id:
            return
        timer = self._timers.pop(entry_id, None)
        if timer and not timer.done():
            timer.cancel()
        entry.current_index += 1
        await self._offer_current(entry)

    async def cancel(self, entry_id: str) -> None:
        entry = self._entries.pop(entry_id, None)
        if not entry:
            return
        timer = self._timers.pop(entry_id, None)
        if timer and not timer.done():
            timer.cancel()
        if entry.ingress_id:
            try:
                await self._room_ops.stop_ingress(entry.ingress_id)
            except Exception:
                pass

    def cancel_by_room(self, room_name: str) -> str | None:
        for eid, entry in list(self._entries.items()):
            if entry.room_name == room_name:
                asyncio.create_task(self.cancel(eid))
                return eid
        return None

    def get_entry(self, entry_id: str) -> QueueEntry | None:
        return self._entries.get(entry_id)

    def list_entries(self) -> list[QueueEntry]:
        return list(self._entries.values())
