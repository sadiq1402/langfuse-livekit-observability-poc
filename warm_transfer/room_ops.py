from __future__ import annotations

import uuid

from livekit.api import LiveKitAPI, AccessToken, VideoGrants
from livekit.protocol.ingress import (
    CreateIngressRequest,
    DeleteIngressRequest,
    IngressAudioOptions,
    IngressInput,
)
from livekit.protocol.room import (
    CreateRoomRequest,
    DeleteRoomRequest,
    RoomParticipantIdentity,
)


class LiveKitRoomOps:
    def __init__(
        self,
        livekit_url: str,
        api_key: str,
        api_secret: str,
        hold_music_url: str,
    ):
        self._url = livekit_url
        self._api_key = api_key
        self._api_secret = api_secret
        self._hold_music_url = hold_music_url

    def _make_api(self) -> LiveKitAPI:
        return LiveKitAPI(self._url, self._api_key, self._api_secret)

    async def remove_participant(self, room: str, identity: str) -> None:
        api = self._make_api()
        try:
            await api.room.remove_participant(
                RoomParticipantIdentity(room=room, identity=identity)
            )
        finally:
            await api.aclose()

    async def start_ingress(self, room: str) -> str:
        api = self._make_api()
        try:
            result = await api.ingress.create_ingress(
                CreateIngressRequest(
                    input_type=IngressInput.URL_INPUT,
                    url=self._hold_music_url,
                    name=f"hold-music-{room}",
                    room_name=room,
                    participant_identity=f"hold-music-{uuid.uuid4().hex[:8]}",
                    participant_name="Hold Music",
                    audio=IngressAudioOptions(),
                )
            )
            return result.ingress_id
        finally:
            await api.aclose()

    async def stop_ingress(self, ingress_id: str) -> None:
        api = self._make_api()
        try:
            await api.ingress.delete_ingress(
                DeleteIngressRequest(ingress_id=ingress_id)
            )
        finally:
            await api.aclose()

    async def create_room(self, name: str, empty_timeout: int = 300) -> None:
        api = self._make_api()
        try:
            await api.room.create_room(
                CreateRoomRequest(name=name, empty_timeout=empty_timeout)
            )
        finally:
            await api.aclose()

    async def delete_room(self, name: str) -> None:
        api = self._make_api()
        try:
            await api.room.delete_room(DeleteRoomRequest(room=name))
        finally:
            await api.aclose()

    def generate_token(self, room: str, identity: str, name: str = "") -> str:
        token = (
            AccessToken(self._api_key, self._api_secret)
            .with_identity(identity)
            .with_name(name or identity)
            .with_grants(VideoGrants(
                room_join=True,
                room=room,
                can_publish=True,
                can_subscribe=True,
            ))
        )
        return token.to_jwt()
