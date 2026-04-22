from __future__ import annotations

import asyncio
import os
from contextlib import asynccontextmanager
from typing import Any
from uuid import uuid4

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from .config import DEMO_ALWAYS_FAIL, MAX_RETRIES, PORT, RABBITMQ_URL
from .rabbitmq import publish_dlq, publish_notification


class NotificationIn(BaseModel):
    idempotencyKey: str = Field(min_length=1)
    recipient: str = Field(min_length=1)
    channels: list[str] = Field(min_length=1)
    message: str = Field(min_length=1)


_idempotency: dict[str, dict[str, Any]] = {}


async def _worker_handler(payload: dict[str, Any], retry: int) -> None:
    if DEMO_ALWAYS_FAIL:
        raise RuntimeError("DEMO_ALWAYS_FAIL")
    await asyncio.sleep(0.05)


async def _worker_loop() -> None:
    from .rabbitmq import consume

    async def handle(payload: dict[str, Any], retry: int) -> None:
        try:
            await _worker_handler(payload, retry)
        except Exception:
            retry += 1
            if retry > MAX_RETRIES:
                await publish_dlq(payload, retry_count=retry)
                return
            # simple exponential backoff
            await asyncio.sleep(min(2**retry, 30))
            await publish_notification(payload, retry_count=retry)

    await consume(handle)


@asynccontextmanager
async def lifespan(_: FastAPI):
    task: asyncio.Task[None] | None = None
    if RABBITMQ_URL:
        task = asyncio.create_task(_worker_loop())
    yield
    if task:
        task.cancel()


app = FastAPI(title="samp-py-notification-system-rabbitmq", lifespan=lifespan)


@app.get("/health")
def health():
    return {"ok": True, "rabbitmq": bool(RABBITMQ_URL)}


@app.post("/api/v1/notifications")
async def enqueue(body: NotificationIn):
    if body.idempotencyKey in _idempotency:
        return {"notificationId": _idempotency[body.idempotencyKey]["notificationId"], "deduped": True}

    nid = f"notif_{uuid4().hex[:10]}"
    payload = {"notificationId": nid, "recipient": body.recipient, "channels": body.channels, "message": body.message}

    if not RABBITMQ_URL:
        raise HTTPException(status_code=500, detail="RABBITMQ_URL not set")

    await publish_notification(payload, retry_count=0)
    _idempotency[body.idempotencyKey] = payload
    return {"notificationId": nid}


if __name__ == "__main__":
    import uvicorn

    os.environ.setdefault("PORT", str(PORT))
    uvicorn.run("app.main:app", host="0.0.0.0", port=PORT, reload=False)
