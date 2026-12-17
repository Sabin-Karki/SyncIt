from __future__ import annotations

from time import time
from uuid import uuid4


class RoomNotFoundError(Exception):
    pass


class ConflictError(Exception):
    pass


class AuthenticationError(Exception):
    pass


class RoomManager:
    """In-memory room, membership, queue, and playback state."""

    def __init__(self):
        self.rooms: dict[str, dict] = {}
        self._tokens: dict[str, dict[str, str]] = {}

    @staticmethod
    def _member(member_id: str, username: str, token: str) -> dict:
        return {"member_id": member_id, "username": username, "token": token}

    def _room(self, room_id: str) -> dict:
        room = self.rooms.get(room_id)
        if room is None:
            raise RoomNotFoundError("Room not found")
        return room

    def create_room(self, host: str) -> dict:
        room_id = str(uuid4())[:8]
        member_id = str(uuid4())
        token = str(uuid4())
        room = {
            "room_id": room_id,
            "host": {"member_id": member_id, "username": host},
            "members": [{"member_id": member_id, "username": host}],
            "queue": [],
            "songs": [],
            "playback": {
                "song": None,
                "position": 0.0,
                "reference_server_time": time(),
                "is_playing": False,
            },
        }
        self.rooms[room_id] = room
        self._tokens[room_id] = {token: member_id}
        return {"room": room, "member_token": token}

    def get_room(self, room_id: str) -> dict:
        return self._room(room_id)

    def join_room(self, room_id: str, username: str) -> dict:
        room = self._room(room_id)
        if any(member["username"].casefold() == username.casefold() for member in room["members"]):
            raise ConflictError("A member with that username is already in the room")
        member_id = str(uuid4())
        token = str(uuid4())
        room["members"].append({"member_id": member_id, "username": username})
        self._tokens[room_id][token] = member_id
        return {"member": room["members"][-1], "member_token": token, "room": room}

    def authenticate(self, room_id: str, token: str | None) -> dict:
        room = self._room(room_id)
        member_id = self._tokens[room_id].get(token or "")
        if member_id is None:
            raise AuthenticationError("A valid member token is required")
        for member in room["members"]:
            if member["member_id"] == member_id:
                return member
        raise AuthenticationError("Member is no longer in the room")

    def require_host(self, room_id: str, token: str | None) -> dict:
        member = self.authenticate(room_id, token)
        if member["member_id"] != self._room(room_id)["host"]["member_id"]:
            raise AuthenticationError("Only the host can control playback")
        return member

    def add_song(self, room_id: str, song: dict, token: str) -> dict:
        member = self.authenticate(room_id, token)
        room = self._room(room_id)
        added_song = {**song, "added_by": member["username"]}
        room["queue"].append(added_song)
        room["songs"].append(added_song)
        return room

    def set_playing(self, room_id: str, token: str, is_playing: bool) -> dict:
        self.require_host(room_id, token)
        room = self._room(room_id)
        playback = room["playback"]
        if is_playing and playback["song"] is None:
            self._advance(room)
        if playback["song"] is None:
            raise ConflictError("There is no song to play")
        if playback["is_playing"] and not is_playing:
            playback["position"] += max(0.0, time() - playback["reference_server_time"])
        playback["reference_server_time"] = time()
        playback["is_playing"] = is_playing
        return playback

    def seek(self, room_id: str, token: str, position: float) -> dict:
        self.require_host(room_id, token)
        if position < 0:
            raise ConflictError("Position must be non-negative")
        playback = self._room(room_id)["playback"]
        if playback["song"] is None:
            raise ConflictError("There is no song to seek")
        playback["position"] = position
        playback["reference_server_time"] = time()
        return playback

    def next_song(self, room_id: str, token: str) -> dict:
        self.require_host(room_id, token)
        room = self._room(room_id)
        self._advance(room)
        return room["playback"]

    @staticmethod
    def _advance(room: dict) -> None:
        song = room["queue"].pop(0) if room["queue"] else None
        room["playback"] = {
            "song": song,
            "position": 0.0,
            "reference_server_time": time(),
            "is_playing": song is not None,
        }
