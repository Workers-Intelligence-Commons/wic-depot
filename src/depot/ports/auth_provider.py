"""Authentication port contracts, HMAC/SHA-256 hashing helpers, and typed auth failures."""

import hashlib
import hmac
from dataclasses import dataclass
from typing import Any, Protocol, runtime_checkable


class AuthError(Exception):
    """Base failure for authentication and account operations."""


class Unauthenticated(AuthError):
    """No valid active session token was supplied."""


class InvalidCredentials(AuthError):
    """The supplied login code, OTP, or OIDC token could not be verified."""


class ChallengeExpired(AuthError):
    """The verification challenge expired or was already consumed."""


class TooManyAttempts(AuthError):
    """The verification challenge reached its maximum failed attempts."""


class LinkConflict(AuthError):
    """The verified login method is already linked to another account."""


class ProviderError(AuthError):
    """An external identity provider or SMTP server failed."""


@dataclass(frozen=True)
class VerifiedIdentity:
    """Identity proof returned by an auth flow after real verification."""

    provider: str
    subject: str
    contact: str


def subject_hash(secret: bytes, provider: str, subject: str) -> bytes:
    """Compute HMAC-SHA256(secret, provider + ':' + subject) for private link lookup."""
    if not secret:
        raise ValueError("identity secret must be non-empty")
    message = f"{provider}:{subject}".encode("utf-8")
    return hmac.new(secret, message, hashlib.sha256).digest()


def token_hash(token: str) -> bytes:
    """Compute SHA-256 digest of a random session token or OTP code."""
    return hashlib.sha256(token.encode("utf-8")).digest()


@runtime_checkable
class OidcProvider(Protocol):
    """Port implemented by OIDC SSO adapters."""

    name: str

    def authorization_url(self, *, state: str, nonce: str, code_challenge: str) -> str: ...
    def start_authorization(self, *, state: str, nonce: str) -> tuple[str, str]: ...
    def exchange_and_verify(
        self,
        *,
        code: str,
        code_verifier: str,
        expected_nonce: str,
    ) -> VerifiedIdentity: ...


@runtime_checkable
class OtpProvider(Protocol):
    """Port implemented by the email one-time passcode verification service."""

    name: str

    def send_code(self, conn: Any, email: str) -> int: ...
    def verify_code(self, conn: Any, email: str, code: str) -> VerifiedIdentity: ...


@runtime_checkable
class EmailSender(Protocol):
    """Port for delivering one-time verification codes over email."""

    def send_otp(self, email: str, code: str, ttl_minutes: int) -> None: ...
