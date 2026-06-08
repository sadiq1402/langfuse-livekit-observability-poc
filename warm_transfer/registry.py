from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone


@dataclass
class AgentInfo:
    agent_id: str
    name: str
    metadata: dict | None = None
    registered_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


class AgentNotFound(Exception):
    pass


class AgentRegistry:
    def __init__(self) -> None:
        self._agents: dict[str, AgentInfo] = {}

    def register(self, agent_id: str, name: str, metadata: dict | None = None) -> AgentInfo:
        agent = AgentInfo(agent_id=agent_id, name=name, metadata=metadata)
        self._agents[agent_id] = agent
        return agent

    def unregister(self, agent_id: str) -> None:
        self._agents.pop(agent_id, None)

    def list_available(self) -> list[AgentInfo]:
        return list(self._agents.values())

    def get_agent(self, agent_id: str) -> AgentInfo | None:
        return self._agents.get(agent_id)

    def is_available(self, agent_id: str) -> bool:
        return agent_id in self._agents
