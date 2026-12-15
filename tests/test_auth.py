import json
import time
from pathlib import Path

from spotify_pipeline.auth import TokenStore, Tokens, get_access_token


class FakeResponse:
    def raise_for_status(self):
        return None

    def json(self):
        return {"access_token": "new-access", "expires_in": 3600}


class FakeSession:
    def __init__(self):
        self.calls = []

    def post(self, url, **kwargs):
        self.calls.append((url, kwargs))
        return FakeResponse()


def test_expired_access_token_is_refreshed_and_refresh_token_retained(tmp_path: Path):
    store = TokenStore(tmp_path / "token.json")
    store.save(Tokens("old-access", "refresh-secret", time.time() - 10, "scope"))
    session = FakeSession()

    access_token = get_access_token(
        client_id="public-client-id", store=store, session=session
    )

    saved = json.loads(store.path.read_text(encoding="utf-8"))
    assert access_token == "new-access"
    assert saved["access_token"] == "new-access"
    assert saved["refresh_token"] == "refresh-secret"
    assert session.calls[0][1]["data"]["grant_type"] == "refresh_token"
    assert session.calls[0][1]["timeout"] == (5, 20)


def test_valid_access_token_does_not_call_refresh(tmp_path: Path):
    store = TokenStore(tmp_path / "token.json")
    store.save(Tokens("current-access", "refresh-secret", time.time() + 3600, "scope"))
    session = FakeSession()

    assert get_access_token(client_id="client", store=store, session=session) == "current-access"
    assert session.calls == []
