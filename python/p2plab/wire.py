"""Wire format shared with the Go implementation"""
from __future__ import annotations

import asyncio
import json
import struct
from dataclasses import dataclass

MAX_MESSAGE_SIZE = 10 * 1024 * 1024
ZERO_ID = bytes(32)


@dataclass
class Message:
    type: str
    from_id: bytes = ZERO_ID   # "from" is a Python keyword
    id: str = ""
    payload: dict | None = None

    def to_json(self) -> bytes:
        body = {"type": self.type, "from": list(self.from_id), "id": self.id}
        if self.payload is not None:      # Go: `json:"payload,omitempty"`
            body["payload"] = self.payload
        return json.dumps(body, separators=(",", ":")).encode()

    @classmethod
    def from_json(cls, data: bytes) -> Message:
        body = json.loads(data)                     # invalid JSON → ValueError
        if not isinstance(body, dict):
            raise ValueError("message must be a JSON object")
        msg_type = body.get("type", "")             # Go: missing field → zero value
        msg_id = body.get("id", "")
        payload = body.get("payload")
        if not isinstance(msg_type, str) or not isinstance(msg_id, str):
            raise ValueError("type and id must be strings")
        if payload is not None and not isinstance(payload, dict):
            raise ValueError("payload must be a JSON object")
        return cls(type=msg_type, from_id=_node_id(body.get("from")), id=msg_id, payload=payload)


def _node_id(raw) -> bytes:
    if raw is None:
        return ZERO_ID
    if not isinstance(raw, list) or not all(
        isinstance(b, int) and not isinstance(b, bool) and 0 <= b <= 255 for b in raw
    ):
        raise ValueError("from must be an array of bytes")
    return bytes(raw[:32]).ljust(32, b"\x00")

def encode_frame(msg: Message) -> bytes:
    """Length-prefixed message, ready to write to a stream."""
    body = msg.to_json()
    return struct.pack(">I", len(body)) + body


def decode_frame(data: bytes) -> Message:
    """Parse one complete frame from bytes (used by tests)."""
    (length,) = struct.unpack(">I", data[:4])
    return Message.from_json(data[4 : 4 + length])


async def read_message(reader: asyncio.StreamReader) -> Message:
    """Read exactly one message from a stream."""
    (length,) = struct.unpack(">I", await reader.readexactly(4))
    if length > MAX_MESSAGE_SIZE:
        raise ValueError(f"message too large: {length} bytes")
    return Message.from_json(await reader.readexactly(length))