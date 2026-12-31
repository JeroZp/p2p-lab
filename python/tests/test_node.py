import asyncio

import pytest
import base64

from p2plab.identity import public_bytes, sign_proof
from p2plab.wire import Message, encode_frame, read_message

from p2plab import node as node_mod
from p2plab.node import Node


async def wait_for(cond, timeout=3.0):
    async with asyncio.timeout(timeout):
        while not cond():
            await asyncio.sleep(0.02)


@pytest.fixture
def fast_heartbeat(monkeypatch):
    monkeypatch.setattr(node_mod, "HEARTBEAT_INTERVAL", 0.05)
    monkeypatch.setattr(node_mod, "HEARTBEAT_TIMEOUT", 0.15)


async def pair(tmp_path):
    a, b = Node(tmp_path / "a.key"), Node(tmp_path / "b.key")
    await b.listen("127.0.0.1", 0)
    await a.dial("127.0.0.1", b.port)
    await wait_for(lambda: b.id in a.peers and a.id in b.peers)
    return a, b


async def test_handshake_registers_both_sides(tmp_path):
    a, b = await pair(tmp_path)
    await a.close()
    await b.close()


async def test_message_reaches_handler(tmp_path):
    a, b = await pair(tmp_path)
    received: asyncio.Queue = asyncio.Queue()

    async def on_ping(msg):
        await received.put(msg)

    b.on("ping", on_ping)
    await a.send(b.id, a.message("ping", "p-1"))
    msg = await asyncio.wait_for(received.get(), 2)
    assert msg.id == "p-1" and msg.from_id == a.id

    await a.close()
    await b.close()


async def test_heartbeat_closes_silent_peer(tmp_path, fast_heartbeat):
    async def silent(reader, writer):   # accepts, never sends anything
        await reader.read()

    server = await asyncio.start_server(silent, "127.0.0.1", 0)
    a = Node(tmp_path / "a.key")
    peer = await a.dial("127.0.0.1", server.sockets[0].getsockname()[1])

    await wait_for(lambda: not peer.alive, timeout=2)
    await a.close()
    server.close()


async def test_heartbeat_keeps_idle_peers_alive(tmp_path, fast_heartbeat):
    a, b = await pair(tmp_path)
    await asyncio.sleep(0.5)            # many timeouts' worth of silence...
    assert b.id in a.peers and a.id in b.peers   # ...but heartbeats kept it alive
    await a.close()
    await b.close()

async def test_impostor_is_rejected(tmp_path):
    a, b = await pair(tmp_path)
    before = b.peers[a.id]

    # The attacker knows a's NodeID and public key, but not its private key
    attacker = Node(tmp_path / "attacker.key")
    reader, writer = await asyncio.open_connection("127.0.0.1", b.port)
    writer.write(encode_frame(Message("handshake", a.id, "handshake", {
        "key": base64.b64encode(public_bytes(a.key)).decode(),
        "nonce": base64.b64encode(bytes(32)).decode(),
    })))
    hello = await read_message(reader)
    sig = sign_proof(attacker.key, base64.b64decode(hello.payload["nonce"]), b.id)
    writer.write(encode_frame(Message("proof", a.id, "proof", {
        "sig": base64.b64encode(sig).decode(),
    })))

    async with asyncio.timeout(2):
        await reader.read()             # b closes the connection
    assert b.peers[a.id] is before

    writer.close()
    await a.close()
    await b.close()