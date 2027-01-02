"""The depot's keys, all drawn from DEPOT_IDENTITY_SECRET, which never leaves the server.

One pair signs decisions: its public key is published, so anyone who holds a
copy of the database checks that each decision is as this depot made it. One
key seals the private contacts of accounts: a copy of the database without the
secret holds no readable contact.
"""

import base64
import hashlib
import json
import os
from datetime import UTC, datetime

from cryptography.exceptions import InvalidSignature, InvalidTag
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.hkdf import HKDF

from .errors import Refused

SEALED = "sealed:v1:"  # what a sealed contact starts with; an address never does
DECISION = b"wic-depot decision v1\n"  # what a signed decision starts with, so no other message reads as one
CONTACT = b"wic-depot contact v1"


def _drawn(secret: bytes, purpose: bytes) -> bytes:
    return HKDF(algorithm=hashes.SHA256(), length=32, salt=None, info=purpose).derive(secret)


def key_id(public_key: bytes) -> str:
    """A short name of a public key, kept with what it signed."""
    return hashlib.sha256(public_key).hexdigest()[:16]


class DepotKeys:
    def __init__(self, identity_secret: bytes):
        if not identity_secret:
            raise ValueError("DEPOT_IDENTITY_SECRET must be non-empty")
        self._signing = Ed25519PrivateKey.from_private_bytes(_drawn(identity_secret, b"wic-depot decisions v1"))
        self._sealing = AESGCM(_drawn(identity_secret, b"wic-depot contacts v1"))
        self.public_key = self._signing.public_key().public_bytes(
            serialization.Encoding.Raw, serialization.PublicFormat.Raw
        )
        self.key_id = key_id(self.public_key)

    def sign(self, message: bytes) -> bytes:
        return self._signing.sign(message)

    def seal(self, contact: str) -> str:
        """The contact, readable only with this depot's secret."""
        nonce = os.urandom(12)
        sealed = self._sealing.encrypt(nonce, contact.encode("utf-8"), CONTACT)
        return f"{SEALED}{base64.b64encode(nonce + sealed).decode('ascii')}"

    def open(self, stored: str) -> str:
        """The contact a value stored by seal holds. A value stored before contacts were sealed is given as it is."""
        if not stored.startswith(SEALED):
            return stored
        raw = base64.b64decode(stored.removeprefix(SEALED))
        try:
            return self._sealing.decrypt(raw[:12], raw[12:], CONTACT).decode("utf-8")
        except InvalidTag:
            raise Refused("this contact was sealed with another DEPOT_IDENTITY_SECRET") from None


def decision_message(
    *, depot: str, number: int, account: str, status: int, made_at: datetime, reason: str | None
) -> bytes:
    """What a decision's signature covers: what never changes in it. The texts it reached are left out, since an
    admitted erasure removes some of them."""
    fields = {
        "depot": depot,
        "number": int(number),
        "account": account,
        "status": int(status),
        "made_at": made_at.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        "reason": reason,
    }
    return DECISION + json.dumps(fields, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def verified(public_key: bytes, message: bytes, signature: bytes) -> bool:
    try:
        Ed25519PublicKey.from_public_bytes(public_key).verify(signature, message)
    except InvalidSignature:
        return False
    return True
