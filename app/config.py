from __future__ import annotations

import os


def env(name: str, default: str | None = None) -> str | None:
    v = os.getenv(name)
    if v is None or v == "":
        return default
    return v


PORT = int(env("PORT", "3000") or "3000")
RABBITMQ_URL = env("RABBITMQ_URL", None)
MAX_RETRIES = int(env("MAX_RETRIES", "5") or "5")
DEMO_ALWAYS_FAIL = (env("DEMO_ALWAYS_FAIL", "false") or "false").lower() == "true"
