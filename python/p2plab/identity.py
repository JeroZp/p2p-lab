"""Node identity, compatible with Go key files.

A Go ed25519 private key file holds 64 bytes: the 32-byte seed followed by
the 32-byte public key. Python reads and writes the same format, so a key
file works with either implementation.
"""
from __future__ import annotations

import hashlib
from pathlib import Path

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
    Ed25519PublicKey,
)

PROOF_CONTEXT = b"p2p-lab handshake v1"


def public_bytes(key: Ed25519PrivateKey) -> bytes:
    return key.public_key().public_bytes(
        serialization.Encoding.Raw, serialization.PublicFormat.Raw
    )


def node_id(key: Ed25519PrivateKey) -> bytes:
    """NodeID = SHA-256 of the raw 32-byte public key, same as Go."""
    return hashlib.sha256(public_bytes(key)).digest()


def load_or_create(path: str | Path) -> tuple[Ed25519PrivateKey, bytes]:
    path = Path(path)
    if path.exists():
        data = path.read_bytes()
        if len(data) != 64:
            raise ValueError(f"invalid key file: expected 64 bytes, got {len(data)}")
        key = Ed25519PrivateKey.from_private_bytes(data[:32])
    else:
        key = Ed25519PrivateKey.generate()
        seed = key.private_bytes(
            serialization.Encoding.Raw,
            serialization.PrivateFormat.Raw,
            serialization.NoEncryption(),
        )
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(seed + public_bytes(key))
        path.chmod(0o600)
    return key, node_id(key)


def sign_proof(key: Ed25519PrivateKey, nonce: bytes, to: bytes) -> bytes:
    """Answer a peer's challenge with our private key."""
    return key.sign(PROOF_CONTEXT + nonce + to)


def verify_proof(from_id: bytes, pub: bytes, nonce: bytes, us: bytes, sig: bytes) -> bool:
    """Did the owner of from_id sign our nonce for us?"""
    if hashlib.sha256(pub).digest() != from_id:
        return False
    try:
        Ed25519PublicKey.from_public_bytes(pub).verify(sig, PROOF_CONTEXT + nonce + us)
    except (InvalidSignature, ValueError):   # ValueError: bad key size
        return False
    return True