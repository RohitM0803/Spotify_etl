"""Spotify Authorization Code with PKCE and local refresh-token storage."""

from __future__ import annotations

import base64
import hashlib
import json
import logging
import os
import secrets
import tempfile
import time
import urllib.parse
import webbrowser
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any

import requests

LOGGER = logging.getLogger(__name__)
AUTHORIZE_URL = "https://accounts.spotify.com/authorize"
TOKEN_URL = "https://accounts.spotify.com/api/token"
SCOPE = "user-read-recently-played"
EXPIRY_SAFETY_SECONDS = 60


class AuthenticationError(RuntimeError):
    """Raised when authorization or token refresh fails safely."""


@dataclass(frozen=True)
class Tokens:
    access_token: str
    refresh_token: str
    expires_at: float
    scope: str


class TokenStore:
    """Read and atomically write user tokens to an ignored local file."""

    def __init__(self, path: Path) -> None:
        self.path = path

    def load(self) -> Tokens:
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
            return Tokens(
                access_token=data["access_token"],
                refresh_token=data["refresh_token"],
                expires_at=float(data["expires_at"]),
                scope=data.get("scope", ""),
            )
        except (OSError, ValueError, KeyError, TypeError) as exc:
            raise AuthenticationError(
                "Spotify tokens are missing or invalid; run the local auth command"
            ) from exc

    def save(self, tokens: Tokens) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        payload = json.dumps(
            {
                "access_token": tokens.access_token,
                "refresh_token": tokens.refresh_token,
                "expires_at": tokens.expires_at,
                "scope": tokens.scope,
            },
            indent=2,
        )
        temporary_name: str | None = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w", encoding="utf-8", dir=self.path.parent,
                prefix=".spotify_tokens_", suffix=".tmp", delete=False
            ) as temporary:
                temporary.write(payload)
                temporary.flush()
                os.fsync(temporary.fileno())
                temporary_name = temporary.name
            try:
                os.chmod(temporary_name, 0o600)
            except OSError:
                # Windows ACLs, rather than POSIX mode bits, control access there.
                pass
            os.replace(temporary_name, self.path)
        finally:
            if temporary_name and os.path.exists(temporary_name):
                os.unlink(temporary_name)


def _new_tokens(data: dict[str, Any], previous_refresh: str | None = None) -> Tokens:
    try:
        access_token = data["access_token"]
        refresh_token = data.get("refresh_token") or previous_refresh
        expires_in = int(data["expires_in"])
        if not access_token or not refresh_token or expires_in <= 0:
            raise ValueError("incomplete token response")
        return Tokens(
            access_token=access_token,
            refresh_token=refresh_token,
            expires_at=time.time() + expires_in,
            scope=data.get("scope", ""),
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise AuthenticationError("Spotify returned an invalid token response") from exc


def _exchange_code(
    *, client_id: str, code: str, verifier: str, redirect_uri: str,
    session: requests.Session | None = None,
) -> Tokens:
    http = session or requests.Session()
    try:
        response = http.post(
            TOKEN_URL,
            data={
                "client_id": client_id,
                "grant_type": "authorization_code",
                "code": code,
                "redirect_uri": redirect_uri,
                "code_verifier": verifier,
            },
            timeout=(5, 20),
        )
        response.raise_for_status()
        return _new_tokens(response.json())
    except requests.RequestException as exc:
        raise AuthenticationError(
            f"Spotify token exchange failed (HTTP {getattr(exc.response, 'status_code', 'network error')})"
        ) from exc
    except ValueError as exc:
        raise AuthenticationError("Spotify returned malformed token JSON") from exc


def authorize(
    *, client_id: str, redirect_uri: str, store: TokenStore,
    session: requests.Session | None = None,
) -> None:
    """Authorize this user in a browser using PKCE and persist tokens locally."""
    parsed = urllib.parse.urlparse(redirect_uri)
    if parsed.scheme != "http" or parsed.hostname not in {"127.0.0.1", "::1"}:
        raise ValueError("For local PKCE, use an http://127.0.0.1:<port>/callback URI")
    if not parsed.port or not parsed.path:
        raise ValueError("The redirect URI must include a port and callback path")

    verifier = secrets.token_urlsafe(64)
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest())
    challenge = challenge.decode("ascii").rstrip("=")
    state = secrets.token_urlsafe(32)
    query = urllib.parse.urlencode(
        {
            "client_id": client_id,
            "response_type": "code",
            "redirect_uri": redirect_uri,
            "scope": SCOPE,
            "state": state,
            "code_challenge_method": "S256",
            "code_challenge": challenge,
        }
    )
    authorization_url = f"{AUTHORIZE_URL}?{query}"
    callback: dict[str, str] = {}

    class CallbackHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler API
            received = urllib.parse.urlparse(self.path)
            values = urllib.parse.parse_qs(received.query)
            if received.path != parsed.path:
                self.send_error(404)
                return
            if values.get("state", [""])[0] != state:
                callback["error"] = "OAuth state did not match"
            elif values.get("error"):
                callback["error"] = values["error"][0]
            else:
                callback["code"] = values.get("code", [""])[0]
            self.send_response(200 if "code" in callback else 400)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.end_headers()
            self.wfile.write(
                b"Spotify authorization received. You can close this window."
                if "code" in callback
                else b"Spotify authorization failed. Check the terminal output."
            )

        def log_message(self, _format: str, *_args: object) -> None:
            # Avoid logging the callback URL, which contains a short-lived code.
            return

    server = HTTPServer((parsed.hostname, parsed.port), CallbackHandler)
    server.timeout = 180
    LOGGER.info("Opening Spotify authorization in your browser")
    webbrowser.open(authorization_url)
    try:
        server.handle_request()
    finally:
        server.server_close()
    if "error" in callback:
        raise AuthenticationError(callback["error"])
    if not callback.get("code"):
        raise AuthenticationError("Spotify authorization timed out or returned no code")
    tokens = _exchange_code(
        client_id=client_id, code=callback["code"], verifier=verifier,
        redirect_uri=redirect_uri, session=session,
    )
    store.save(tokens)
    LOGGER.info("Spotify authorization completed; tokens were saved locally")


def refresh_tokens(
    *, client_id: str, store: TokenStore, session: requests.Session | None = None,
) -> Tokens:
    """Refresh an expired access token and safely retain a rotated refresh token."""
    previous = store.load()
    http = session or requests.Session()
    try:
        response = http.post(
            TOKEN_URL,
            data={
                "client_id": client_id,
                "grant_type": "refresh_token",
                "refresh_token": previous.refresh_token,
            },
            timeout=(5, 20),
        )
        response.raise_for_status()
        tokens = _new_tokens(response.json(), previous_refresh=previous.refresh_token)
    except requests.HTTPError as exc:
        status = exc.response.status_code if exc.response is not None else "unknown"
        if status == 400:
            raise AuthenticationError(
                "Spotify rejected the refresh token; reauthorize with the local auth command"
            ) from exc
        raise AuthenticationError(f"Spotify token refresh failed (HTTP {status})") from exc
    except requests.RequestException as exc:
        raise AuthenticationError("Spotify token refresh failed due to a network error") from exc
    except ValueError as exc:
        raise AuthenticationError("Spotify returned malformed token JSON") from exc
    store.save(tokens)
    return tokens


def get_access_token(
    *, client_id: str, store: TokenStore, session: requests.Session | None = None,
) -> str:
    """Return a usable token, refreshing shortly before its expiry."""
    tokens = store.load()
    if tokens.expires_at <= time.time() + EXPIRY_SAFETY_SECONDS:
        tokens = refresh_tokens(client_id=client_id, store=store, session=session)
    return tokens.access_token
