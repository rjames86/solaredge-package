# -*- coding: utf-8 -*-
"""
SolarEdge V2 "Site Access" OAuth 2.0 token management.

SolarEdge rotates the refresh token on every use (the old one is invalidated
the instant a new one is issued), so the new pair must be persisted before
it's used for anything else. The access token is short-lived (~2h per
SolarEdge's docs); callers should request one via get_access_token() for
every poll rather than caching it themselves.

The first token pair can't be obtained here -- it requires a human to log
into SolarEdge and approve the consent screen. Run bootstrap_oauth.py once
to create the initial oauth_state.json this module reads.
"""

import base64
import json
import logging
import os
import shutil
import time
from pathlib import Path

import requests
import secrets
from pythonjsonlogger import jsonlogger

TOKEN_URL = "https://monitoringapi.solaredge.com/v2/oauth2/token"
REVOKE_URL = "https://monitoringapi.solaredge.com/v2/oauth2/revoke-token"

OAUTH_STATE_PATH = Path("/var/lib/solaredge_collector/oauth_state.json")

# Refresh this long before actual expiry so a slow request never hands back
# a token that expires mid-flight.
TOKEN_EXPIRY_MARGIN_SECONDS = 300

handler = logging.StreamHandler()
handler.setFormatter(jsonlogger.JsonFormatter('%(asctime)s %(name)s %(levelname)s %(message)s'))
logger = logging.getLogger(__name__)
logger.addHandler(handler)
logger.setLevel(logging.INFO)


class OAuthNotBootstrapped(RuntimeError):
    """Raised when oauth_state.json doesn't exist yet -- run bootstrap_oauth.py first."""


def _is_valid_state(data) -> bool:
    return isinstance(data, dict) and all(
        k in data for k in ("access_token", "refresh_token", "expires_at")
    )


def load_state(path: Path = OAUTH_STATE_PATH) -> dict:
    """Loads the persisted token pair, falling back to the backup copy.

    Mirrors grid_mqtt.load_state()'s recovery behavior: a corrupt primary
    file must never be treated as "no tokens" when a good backup exists.
    """
    bak_path = path.with_suffix(path.suffix + ".bak")
    for candidate in (path, bak_path):
        if not candidate.exists():
            continue
        try:
            with open(candidate) as f:
                data = json.load(f)
        except (json.JSONDecodeError, OSError) as e:
            logger.error("Failed to read OAuth state file", extra={"path": str(candidate), "error": str(e)})
            continue
        if _is_valid_state(data):
            if candidate != path:
                logger.warning("Primary OAuth state was unreadable; recovered from backup", extra={"path": str(candidate)})
            return data
        logger.error("OAuth state file has an unexpected shape; ignoring", extra={"path": str(candidate)})
    raise OAuthNotBootstrapped(
        f"No valid OAuth state at {path} -- run bootstrap_oauth.py once to authorize this app."
    )


def save_state_atomic(state: dict, path: Path = OAUTH_STATE_PATH) -> None:
    """Writes the token pair atomically and keeps a backup of the prior version."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    bak_path = path.with_suffix(path.suffix + ".bak")
    with open(tmp_path, "w") as f:
        json.dump(state, f)
        f.flush()
        os.fsync(f.fileno())
    if path.exists():
        shutil.copyfile(path, bak_path)
    os.replace(tmp_path, path)


def _token_request(data: dict) -> dict:
    basic = base64.b64encode(
        f"{secrets.solaredge_client_id}:{secrets.solaredge_client_secret}".encode()
    ).decode()
    resp = requests.post(
        TOKEN_URL,
        data=data,
        headers={
            "Authorization": f"Basic {basic}",
            "Content-Type": "application/x-www-form-urlencoded",
            "Accept": "application/json",
        },
        timeout=15,
    )
    if resp.status_code != 200:
        raise RuntimeError(f"SolarEdge token request failed ({resp.status_code}): {resp.text}")
    return resp.json()


def exchange_code_for_tokens(code: str, redirect_uri: str) -> dict:
    """Used only by bootstrap_oauth.py for the one-time authorization-code exchange."""
    body = _token_request({
        "grant_type": "authorization_code",
        "code": code,
        "redirect_uri": redirect_uri,
    })
    return _persist_token_response(body)


def _persist_token_response(body: dict) -> dict:
    state = {
        "access_token": body["access_token"],
        "refresh_token": body["refresh_token"],
        "expires_at": time.time() + body.get("expires_in", 7200),
    }
    save_state_atomic(state)
    return state


def get_access_token() -> str:
    """Returns a valid access token, transparently refreshing (and persisting
    the rotated pair) if the current one is expired or near-expiry."""
    state = load_state()
    if time.time() < state["expires_at"] - TOKEN_EXPIRY_MARGIN_SECONDS:
        return state["access_token"]

    logger.info("Access token near expiry; refreshing")
    body = _token_request({
        "grant_type": "refresh_token",
        "refresh_token": state["refresh_token"],
    })
    state = _persist_token_response(body)
    logger.info("Refreshed OAuth token", extra={"expires_in": body.get("expires_in")})
    return state["access_token"]
