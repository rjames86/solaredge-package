#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
One-time SolarEdge V2 "Site Access" OAuth authorization.

This can't be automated end-to-end: it requires a human to log into
SolarEdge and approve a consent screen. Run this once (from a machine with
a browser, or copy the printed URL to one), then the resulting
oauth_state.json lets main.py refresh tokens unattended forever after.

Usage:
    python3 bootstrap_oauth.py

It will prompt for:
  - the authorize URL (check your Application's page on
    developer.solaredge.com for a ready-made "Authorization"/"Connect"
    link -- that's more reliable than hand-building one)
  - the redirect URI you registered for this Application
  - the full redirect URL you land on after approving access (or just the
    `code` query param, if you'd rather copy that alone)

Run this from inside the solaredge-collector container so it writes
oauth_state.json to the same volume main.py reads from:
    docker compose run --rm solaredge-collector python3 bootstrap_oauth.py
"""
import sys
import urllib.parse
import webbrowser

import oauth


def ask(prompt: str) -> str:
    return input(f"{prompt}: ").strip()


def extract_code(text: str) -> str:
    """Accepts either a bare code or a full redirect URL containing ?code=..."""
    text = text.strip()
    if "code=" in text:
        query = urllib.parse.urlparse(text).query or text.split("?", 1)[-1]
        codes = urllib.parse.parse_qs(query).get("code")
        if codes:
            return codes[0]
    return text


def main() -> int:
    authorize_url = ask("Authorize URL (from your Application's page on developer.solaredge.com)")
    redirect_uri = ask("Redirect URI registered for this Application")

    url = authorize_url
    if "response_type=" not in url:
        sep = "&" if "?" in url else "?"
        url = url + sep + urllib.parse.urlencode({
            "response_type": "code",
            "redirect_uri": redirect_uri,
        })

    print(f"\nOpening your browser. Log in and approve access:\n\n{url}\n")
    try:
        webbrowser.open(url)
    except Exception:
        pass
    print(
        "You'll land on your redirect URI (the page may fail to load -- that's fine).\n"
        "Copy the full address from the browser's address bar and paste it below."
    )
    raw = ask("Redirect URL (or just the code)")
    code = extract_code(raw)
    if not code:
        print("No code found in that input.", file=sys.stderr)
        return 1

    state = oauth.exchange_code_for_tokens(code, redirect_uri)
    print(f"\nSuccess. Token pair written to {oauth.OAUTH_STATE_PATH}")
    print(f"Access token expires at (unix time): {state['expires_at']:.0f}")
    print(
        "\nmain.py will refresh automatically from here. Nothing else to do --"
        " you should not need to run this script again unless the refresh"
        " token is revoked or expires from 14+ days of disuse."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
