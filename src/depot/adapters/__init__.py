"""Concrete external adapters implementing depot.ports contracts."""

from .http_follow import HttpFollowTransport
from .local_store import LocalSegmentStore
from .observed_store import ObservedSegmentStore
from .oidc_provider import OidcAuthProvider, OidcConfig, generate_pkce_pair
from .s3_store import S3Config, S3SegmentStore
from .smtp_mailer import SmtpConfig, SmtpEmailSender
from .terminal_mailer import TerminalEmailSender

__all__ = [
    "HttpFollowTransport",
    "LocalSegmentStore",
    "ObservedSegmentStore",
    "OidcAuthProvider",
    "OidcConfig",
    "S3Config",
    "S3SegmentStore",
    "SmtpConfig",
    "SmtpEmailSender",
    "TerminalEmailSender",
    "generate_pkce_pair",
]
