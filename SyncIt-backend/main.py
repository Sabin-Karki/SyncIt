from __future__ import annotations

import asyncio
import io
import os
import socket
from pathlib import Path
from time import time
from uuid import uuid4

from fastapi import FastAPI, File, Header, HTTPException, UploadFile, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, Response
from fastapi.staticfiles import StaticFiles

from room_manager import (
    AuthenticationError,
    ConflictError,
    RoomManager,
    RoomNotFoundError,
)

app = FastAPI(title="SyncIt")
room_manager = RoomManager()

UPLOAD_DIR = Path(__file__).resolve().parent / "uploads"
STATIC_DIR = Path(__file__).resolve().parent / "static"
MAX_UPLOAD_SIZE = 25 * 1024 * 1024
ALLOWED_EXTENSIONS = {".mp3", ".wav", ".ogg", ".m4a", ".flac"}
CHUNK_SIZE = 1024 * 1024


class ConnectionManager:
    def __init__(self):
        self.rooms: dict[str, set[WebSocket]] = {}
        self._lock = asyncio.Lock()

    async def connect(self, room_id: str, websocket: WebSocket) -> None:
        await websocket.accept()
        async with self._lock:
            self.rooms.setdefault(room_id, set()).add(websocket)

    async def disconnect(self, room_id: str, websocket: WebSocket) -> None:
        async with self._lock:
            sockets = self.rooms.get(room_id)
            if sockets is not None:
                sockets.discard(websocket)
                if not sockets:
                    self.rooms.pop(room_id, None)

    async def broadcast(self, room_id: str, event: str, data: dict) -> None:
        message = {"type": event, "data": data, "server_time": time()}
        async with self._lock:
            sockets = list(self.rooms.get(room_id, set()))
        if not sockets:
            return
        results = await asyncio.gather(
            *(socket.send_json(message) for socket in sockets), return_exceptions=True
        )
        for socket, result in zip(sockets, results):
            if isinstance(result, Exception):
                await self.disconnect(room_id, socket)


connections = ConnectionManager()


def manager_error(exc: Exception) -> HTTPException:
    if isinstance(exc, RoomNotFoundError):
        return HTTPException(status_code=404, detail=str(exc))
    if isinstance(exc, ConflictError):
        return HTTPException(status_code=409, detail=str(exc))
    if isinstance(exc, AuthenticationError):
        status = 401 if "token" in str(exc).lower() or "member" in str(exc).lower() else 403
        return HTTPException(status_code=status, detail=str(exc))
    raise exc


def member_token(x_member_token: str | None) -> str:
    if not x_member_token:
        raise HTTPException(status_code=401, detail="X-Member-Token header is required")
    return x_member_token


@app.get("/")
def home():
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/time")
def server_time():
    """Unix time in seconds; clients can compare it with their request midpoint."""
    return {"server_time": time()}


@app.get("/rooms/{room_id}/qr")
def room_qr(room_id: str):
    try:
        room_manager.get_room(room_id)
    except RoomNotFoundError as exc:
        raise manager_error(exc)

    base_url = os.getenv("SYNCIT_BASE_URL", "").rstrip("/")
    if not base_url:
        base_url = f"http://{_detect_lan_ip()}:8000"
    join_url = f"{base_url}/join/{room_id}"
    try:
        import qrcode

        qr = qrcode.make(join_url)
        output = io.BytesIO()
        qr.save(output, format="PNG")
    except ImportError as exc:
        raise HTTPException(status_code=503, detail="QR support requires the qrcode[pil] package") from exc
    return Response(content=output.getvalue(), media_type="image/png", headers={"X-Join-URL": join_url})


def _detect_lan_ip() -> str:
    """Ask the routing table which local interface would reach an outside network."""
    probe = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        probe.connect(("192.0.2.1", 80))
        return probe.getsockname()[0]
    except OSError:
        return "127.0.0.1"
    finally:
        probe.close()


@app.get("/join/{room_id}")
def join_page(room_id: str):
    try:
        room_manager.get_room(room_id)
    except RoomNotFoundError as exc:
        raise manager_error(exc)
    return FileResponse(STATIC_DIR / "index.html")


@app.post("/rooms")
def create_room(host: str = "Host"):
    return room_manager.create_room(host)


@app.get("/rooms/{room_id}")
def get_room(room_id: str):
    try:
        return room_manager.get_room(room_id)
    except (RoomNotFoundError, ConflictError, AuthenticationError) as exc:
        raise manager_error(exc)


@app.post("/rooms/{room_id}/join")
async def join_room(room_id: str, username: str):
    try:
        result = room_manager.join_room(room_id, username)
    except (RoomNotFoundError, ConflictError, AuthenticationError) as exc:
        raise manager_error(exc)
    await connections.broadcast(room_id, "member_joined", {"member": result["member"]})
    return result


@app.post("/rooms/{room_id}/songs", status_code=201)
async def upload_song(
    room_id: str,
    file: UploadFile = File(...),
    x_member_token: str | None = Header(default=None),
):
    token = member_token(x_member_token)
    try:
        room_manager.authenticate(room_id, token)
    except (RoomNotFoundError, ConflictError, AuthenticationError) as exc:
        raise manager_error(exc)

    original_name = Path(file.filename or "").name
    extension = Path(original_name).suffix.lower()
    if extension not in ALLOWED_EXTENSIONS:
        raise HTTPException(status_code=415, detail="Unsupported audio file extension")

    UPLOAD_DIR.mkdir(parents=True, exist_ok=True)
    song_id = str(uuid4())
    stored_name = f"{song_id}{extension}"
    destination = UPLOAD_DIR / stored_name
    size = 0
    try:
        with destination.open("wb") as output:
            while chunk := await file.read(CHUNK_SIZE):
                size += len(chunk)
                if size > MAX_UPLOAD_SIZE:
                    raise HTTPException(status_code=413, detail="File exceeds 25 MiB limit")
                output.write(chunk)
    except HTTPException:
        destination.unlink(missing_ok=True)
        raise
    finally:
        await file.close()

    song = {"id": song_id, "title": Path(original_name).stem, "filename": stored_name}
    try:
        room = room_manager.add_song(room_id, song, token)
    except (RoomNotFoundError, ConflictError, AuthenticationError) as exc:
        destination.unlink(missing_ok=True)
        raise manager_error(exc)
    await connections.broadcast(room_id, "queue_changed", {"queue": room["queue"]})
    return {"song": room["queue"][-1], "queue": room["queue"]}


@app.get("/rooms/{room_id}/songs/{song_id}/stream")
def stream_song(room_id: str, song_id: str, range_header: str | None = Header(default=None, alias="Range")):
    try:
        room = room_manager.get_room(room_id)
    except RoomNotFoundError as exc:
        raise manager_error(exc)
    song = next((item for item in room["songs"] if item["id"] == song_id), None)
    if song is None:
        raise HTTPException(status_code=404, detail="Song not found")
    path = UPLOAD_DIR / song["filename"]
    if not path.is_file():
        raise HTTPException(status_code=404, detail="Song file not found")

    file_size = path.stat().st_size
    start, end = 0, file_size - 1
    status_code = 200
    headers = {"Accept-Ranges": "bytes", "Content-Type": _content_type(path.suffix)}
    if range_header:
        try:
            unit, value = range_header.strip().split("=", 1)
            if unit != "bytes" or "," in value:
                raise ValueError
            first, last = value.split("-", 1)
            if first:
                start = int(first)
                end = int(last) if last else end
            else:
                suffix_length = int(last)
                start = max(0, file_size - suffix_length)
            if start < 0 or start >= file_size or end < start:
                raise ValueError
            end = min(end, file_size - 1)
        except ValueError:
            return Response(status_code=416, headers={"Content-Range": f"bytes */{file_size}"})
        status_code = 206
        headers["Content-Range"] = f"bytes {start}-{end}/{file_size}"
    with path.open("rb") as source:
        source.seek(start)
        body = source.read(end - start + 1)
    headers["Content-Length"] = str(len(body))
    return Response(content=body, status_code=status_code, headers=headers)


def _content_type(extension: str) -> str:
    return {
        ".mp3": "audio/mpeg",
        ".wav": "audio/wav",
        ".ogg": "audio/ogg",
        ".m4a": "audio/mp4",
        ".flac": "audio/flac",
    }.get(extension, "application/octet-stream")


async def _playback_action(room_id: str, token: str, action: str, position: float | None = None):
    try:
        if action == "play":
            playback = room_manager.set_playing(room_id, token, True)
        elif action == "pause":
            playback = room_manager.set_playing(room_id, token, False)
        elif action == "seek":
            playback = room_manager.seek(room_id, token, position or 0)
        else:
            playback = room_manager.next_song(room_id, token)
        room = room_manager.get_room(room_id)
    except (RoomNotFoundError, ConflictError, AuthenticationError) as exc:
        raise manager_error(exc)
    await connections.broadcast(room_id, "playback_changed", {"playback": playback})
    if action == "next":
        await connections.broadcast(room_id, "queue_changed", {"queue": room["queue"]})
    return playback


@app.post("/rooms/{room_id}/play")
async def play(room_id: str, x_member_token: str | None = Header(default=None)):
    return await _playback_action(room_id, member_token(x_member_token), "play")


@app.post("/rooms/{room_id}/pause")
async def pause(room_id: str, x_member_token: str | None = Header(default=None)):
    return await _playback_action(room_id, member_token(x_member_token), "pause")


@app.post("/rooms/{room_id}/seek")
async def seek(room_id: str, position: float, x_member_token: str | None = Header(default=None)):
    return await _playback_action(room_id, member_token(x_member_token), "seek", position)


@app.post("/rooms/{room_id}/next")
async def next_song(room_id: str, x_member_token: str | None = Header(default=None)):
    return await _playback_action(room_id, member_token(x_member_token), "next")


@app.websocket("/ws/rooms/{room_id}")
async def room_websocket(websocket: WebSocket, room_id: str, token: str):
    try:
        room_manager.authenticate(room_id, token)
    except (RoomNotFoundError, AuthenticationError):
        await websocket.close(code=4404 if room_id not in room_manager.rooms else 4401)
        return
    member = room_manager.authenticate(room_id, token)
    await connections.connect(room_id, websocket)
    await connections.broadcast(room_id, "member_joined", {"member": member})
    try:
        while True:
            message = await websocket.receive_json()
            if isinstance(message, dict) and message.get("type") == "ping":
                received = time()
                await websocket.send_json({
                    "type": "pong",
                    "client_time": message.get("client_time"),
                    "server_received_time": received,
                    "server_time": time(),
                })
    except WebSocketDisconnect:
        pass
    finally:
        await connections.disconnect(room_id, websocket)
        await connections.broadcast(room_id, "member_left", {"member_id": member["member_id"]})


app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=8000)
