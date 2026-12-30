"""Email one-time passcode (OTP) verification service using accounts repository and EmailSender port."""

import hmac
import logging
import secrets
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

import psycopg

from ..ports.auth_provider import (
    AuthError,
    ChallengeExpired,
    EmailSender,
    InvalidCredentials,
    TooManyAttempts,
    VerifiedIdentity,
    subject_hash,
    token_hash,
)
from ..repositories import accounts as accounts_repo

logger = logging.getLogger(__name__)
DEFAULT_OTP_TTL = timedelta(minutes=10)
DEFAULT_MAX_ATTEMPTS = 5
MAX_CODES_PER_WINDOW = 5


def normalize_email(email: str) -> str:
    """Validate and normalize an email address for hashing and delivery."""
    cleaned = email.strip().lower()
    if not cleaned or "@" not in cleaned or cleaned.startswith("@") or cleaned.endswith("@"):
        raise InvalidCredentials(f"invalid email address: {email!r}")
    local, _, domain = cleaned.partition("@")
    if not local or "." not in domain or "@" in domain:
        raise InvalidCredentials(f"invalid email address: {email!r}")
    return cleaned


class EmailOtpAuthProvider:
    """Verifies email ownership via short-lived 8-digit OTP codes without storing plaintext codes."""

    name = "email"

    def __init__(
        self,
        identity_secret: bytes,
        *,
        sink: Callable[[str, str], None] | None = None,
        sender: EmailSender | None = None,
        ttl: timedelta = DEFAULT_OTP_TTL,
        max_attempts: int = DEFAULT_MAX_ATTEMPTS,
    ):
        if not identity_secret:
            raise ValueError("DEPOT_IDENTITY_SECRET must be non-empty")
        self.identity_secret = bytes(identity_secret)
        self.sink = sink
        self.sender = sender
        self.ttl = ttl
        self.max_attempts = max_attempts

    def send_code(self, conn: psycopg.Connection, email: str) -> int:
        """Create a hashed OTP challenge and send the plaintext code via EmailSender or dev sink."""
        normalized = normalize_email(email)
        code = f"{secrets.randbelow(10**8):08d}"
        email_digest = subject_hash(self.identity_secret, self.name, normalized)
        code_digest = token_hash(code)
        expires_at = datetime.now(UTC) + self.ttl

        with conn.transaction():
            recent_count = accounts_repo.count_recent_otp_challenges(conn, email_digest)
            if recent_count >= MAX_CODES_PER_WINDOW:
                raise TooManyAttempts("too many verification codes requested; wait before retrying")
            challenge_id = accounts_repo.insert_otp_challenge(
                conn, email_digest, code_digest, normalized, expires_at
            )

        self._deliver(normalized, code)
        return challenge_id

    def verify_code(self, conn: psycopg.Connection, email: str, code: str) -> VerifiedIdentity:
        """Verify an OTP code for email and consume the challenge on success."""
        normalized = normalize_email(email)
        email_digest = subject_hash(self.identity_secret, self.name, normalized)
        candidate_digest = token_hash(code.strip())

        error: AuthError | None = None
        with conn.transaction():
            row = accounts_repo.fetch_latest_otp_challenge_for_update(conn, email_digest)
            if row is None:
                raise ChallengeExpired("no verification code was requested for this email")
            challenge_id, expected_hash, contact, attempts, expires_at, consumed_at = row
            if consumed_at is not None or expires_at <= datetime.now(UTC):
                raise ChallengeExpired("verification code has expired or was already used")
            if attempts >= self.max_attempts:
                raise TooManyAttempts("verification code reached maximum attempts")
            total_attempts = accounts_repo.sum_recent_otp_attempts(conn, email_digest)
            if total_attempts >= self.max_attempts:
                raise TooManyAttempts("verification code reached maximum attempts")

            if not hmac.compare_digest(bytes(expected_hash), candidate_digest):
                accounts_repo.increment_otp_attempts(conn, challenge_id)
                failed = attempts + 1
                error = (
                    TooManyAttempts("verification code reached maximum attempts")
                    if failed >= self.max_attempts
                    else InvalidCredentials("invalid verification code")
                )
            else:
                accounts_repo.consume_otp_challenge(conn, challenge_id)

        # Raise after committing so the failed attempt counter is persisted.
        if error is not None:
            raise error

        return VerifiedIdentity(provider=self.name, subject=normalized, contact=contact)

    def _deliver(self, email: str, code: str) -> None:
        if self.sink is not None:
            self.sink(email, code)
            return
        if self.sender is None:
            logger.warning("EmailOtpAuthProvider dev mode (no SMTP): code for %s is %s", email, code)
            return
        self.sender.send_otp(email, code, int(self.ttl.total_seconds() // 60))


def purge_expired_otp_challenges(conn: psycopg.Connection) -> int:
    """Blank contacts on consumed/expired OTP challenges and purge rows older than 1 hour."""
    return accounts_repo.purge_expired_otp_challenges(conn)
