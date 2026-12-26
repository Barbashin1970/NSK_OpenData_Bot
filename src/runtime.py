"""Runtime operating modes for always-on collection and cached demonstrations."""

import os

LIVE = "LIVE"
DEMO = "DEMO"


def app_mode() -> str:
    mode = os.environ.get("APP_MODE", LIVE).strip().upper() or LIVE
    if mode not in (LIVE, DEMO):
        raise ValueError("APP_MODE должен быть LIVE или DEMO")
    return mode


def automatic_refresh_enabled() -> bool:
    return app_mode() == LIVE
