"""OpenID Connect (OIDC) adapter implementing AuthProvider with PKCE and JWKS verification."""

import base64
import hashlib
import json
import secrets
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass

import jwt

from ..ports.auth_provider import InvalidCredentials, ProviderError
from ..ports.auth_provider import VerifiedIdentity
from ..telemetry import call


@dataclass(frozen=True)
class OidcConfig:
    issuer: str
    client_id: str
    client_secret: str | None
    redirect_uri: str
    scopes: str = "openid email"
    provider_name: str = "oidc"
    timeout: float = 10.0


def generate_pkce_pair() -> tuple[str, str]:
    """Return (code_verifier, S256 code_challenge)."""
    verifier = secrets.token_urlsafe(48)
    digest = hashlib.sha256(verifier.encode("ascii")).digest()
    challenge = base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")
    return verifier, challenge


class OidcAuthProvider:
    """Verifies user identities against an organization SSO or standard OIDC provider."""

    def __init__(self, config: OidcConfig):
        self.config = config
        self.name = config.provider_name
        self._discovery: dict | None = None
        self._jwks_client: jwt.PyJWKClient | None = None

    def discover(self) -> dict:
        """Fetch and cache the provider's OpenID discovery document."""
        if self._discovery is not None:
            return self._discovery
        url = f"{self.config.issuer.rstrip('/')}/.well-known/openid-configuration"
        doc = self._get_json(url)
        for required in ("authorization_endpoint", "token_endpoint", "jwks_uri"):
            if required not in doc:
                raise ProviderError(f"OIDC discovery document missing {required!r}")
        self._discovery = doc
        self._jwks_client = jwt.PyJWKClient(doc["jwks_uri"], timeout=self.config.timeout)
        return doc

    def authorization_url(self, *, state: str, nonce: str, code_challenge: str) -> str:
        """Build the OIDC authorization redirect URL using PKCE S256."""
        doc = self.discover()
        params = {
            "response_type": "code",
            "client_id": self.config.client_id,
            "redirect_uri": self.config.redirect_uri,
            "scope": self.config.scopes,
            "state": state,
            "nonce": nonce,
            "code_challenge": code_challenge,
            "code_challenge_method": "S256",
        }
        return f"{doc['authorization_endpoint']}?{urllib.parse.urlencode(params)}"

    def start_authorization(self, *, state: str, nonce: str) -> tuple[str, str]:
        """Generate a PKCE pair and return (authorization_url, code_verifier)."""
        verifier, challenge = generate_pkce_pair()
        return self.authorization_url(state=state, nonce=nonce, code_challenge=challenge), verifier

    def exchange_and_verify(
        self,
        *,
        code: str,
        code_verifier: str,
        expected_nonce: str | None = None,
    ) -> VerifiedIdentity:
        """Exchange an authorization code and verify the signed ID token against JWKS."""
        doc = self.discover()
        assert self._jwks_client is not None

        form = {
            "grant_type": "authorization_code",
            "code": code,
            "redirect_uri": self.config.redirect_uri,
            "client_id": self.config.client_id,
            "code_verifier": code_verifier,
        }
        if self.config.client_secret:
            form["client_secret"] = self.config.client_secret

        token_data = self._post_form(doc["token_endpoint"], form)
        id_token = token_data.get("id_token")
        if not id_token or not isinstance(id_token, str):
            raise InvalidCredentials("OIDC token response did not include an id_token")

        try:
            with call("oidc", "signing_key"):
                signing_key = self._jwks_client.get_signing_key_from_jwt(id_token)
            claims = jwt.decode(
                id_token,
                signing_key.key,
                algorithms=["RS256", "ES256"],
                audience=self.config.client_id,
                issuer=doc.get("issuer", self.config.issuer),
                options={"require": ["sub", "exp", "iat"]},
            )
        except jwt.PyJWKClientError as error:
            raise ProviderError(f"failed to load OIDC JWKS key: {error}") from error
        except jwt.InvalidTokenError as error:
            raise InvalidCredentials(f"invalid OIDC id_token: {error}") from error

        if expected_nonce is not None and claims.get("nonce") != expected_nonce:
            raise InvalidCredentials("OIDC id_token nonce mismatch")

        subject = str(claims["sub"])
        contact = claims.get("email")
        email_verified = claims.get("email_verified")
        if contact and email_verified is not True:
            raise InvalidCredentials("OIDC email claim is not verified")
        if not contact and token_data.get("access_token") and doc.get("userinfo_endpoint"):
            userinfo = self._get_json(
                doc["userinfo_endpoint"],
                headers={"Authorization": f"Bearer {token_data['access_token']}"},
            )
            contact = userinfo.get("email")
            if contact and userinfo.get("email_verified") is not True:
                raise InvalidCredentials("OIDC userinfo email claim is not verified")
        if not contact or not isinstance(contact, str):
            raise InvalidCredentials("OIDC provider did not supply a verified contact email")

        return VerifiedIdentity(provider=self.name, subject=subject, contact=contact.strip().lower())

    _MAX_RESPONSE_BYTES = 1 << 20  # 1 MiB

    def _get_json(self, url: str, headers: dict[str, str] | None = None) -> dict:
        req = urllib.request.Request(url, headers=headers or {}, method="GET")
        try:
            with call("oidc", "get"), urllib.request.urlopen(req, timeout=self.config.timeout) as resp:
                raw = resp.read(self._MAX_RESPONSE_BYTES + 1)
                if len(raw) > self._MAX_RESPONSE_BYTES:
                    raise ProviderError(f"OIDC GET {url} exceeded {self._MAX_RESPONSE_BYTES} bytes")
                return json.loads(raw.decode("utf-8"))
        except (OSError, ValueError, urllib.error.URLError) as error:
            raise ProviderError(f"OIDC GET {url} failed: {error}") from error

    def _post_form(self, url: str, form: dict[str, str]) -> dict:
        body = urllib.parse.urlencode(form).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=body,
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            method="POST",
        )
        try:
            with call("oidc", "token"), urllib.request.urlopen(req, timeout=self.config.timeout) as resp:
                raw = resp.read(self._MAX_RESPONSE_BYTES + 1)
                if len(raw) > self._MAX_RESPONSE_BYTES:
                    raise ProviderError(f"OIDC POST {url} exceeded {self._MAX_RESPONSE_BYTES} bytes")
                return json.loads(raw.decode("utf-8"))
        except urllib.error.HTTPError as error:
            if 400 <= error.code < 500:
                raise InvalidCredentials(f"OIDC token endpoint rejected code ({error.code})") from error
            raise ProviderError(f"OIDC token endpoint failed ({error.code})") from error
        except (OSError, ValueError, urllib.error.URLError) as error:
            raise ProviderError(f"OIDC POST {url} failed: {error}") from error
