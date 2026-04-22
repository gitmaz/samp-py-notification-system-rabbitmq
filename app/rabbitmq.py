from __future__ import annotations

import json
from typing import Any, Awaitable, Callable

from aio_pika import DeliveryMode, ExchangeType, Message, connect_robust

from .config import RABBITMQ_URL


QUEUE = "notifications"
DLQ = "notifications.dlq"
EXCHANGE = "notifications.ex"


async def ensure_topology():
    if not RABBITMQ_URL:
        raise RuntimeError("RABBITMQ_URL is required")
    conn = await connect_robust(RABBITMQ_URL)
    ch = await conn.channel()
    ex = await ch.declare_exchange(EXCHANGE, ExchangeType.DIRECT, durable=True)
    dlq = await ch.declare_queue(DLQ, durable=True)
    q = await ch.declare_queue(QUEUE, durable=True)
    await q.bind(ex, routing_key="notify")
    await dlq.bind(ex, routing_key="dlq")
    return conn, ch, ex, q, dlq


async def publish_notification(payload: dict[str, Any], *, retry_count: int = 0) -> None:
    conn, ch, ex, *_ = await ensure_topology()
    try:
        body = json.dumps(payload).encode("utf-8")
        msg = Message(
            body=body,
            content_type="application/json",
            delivery_mode=DeliveryMode.PERSISTENT,
            headers={"x-retry-count": retry_count},
        )
        await ex.publish(msg, routing_key="notify")
    finally:
        await ch.close()
        await conn.close()


async def publish_dlq(payload: dict[str, Any], *, retry_count: int) -> None:
    conn, ch, ex, *_ = await ensure_topology()
    try:
        body = json.dumps(payload).encode("utf-8")
        msg = Message(
            body=body,
            content_type="application/json",
            delivery_mode=DeliveryMode.PERSISTENT,
            headers={"x-retry-count": retry_count},
        )
        await ex.publish(msg, routing_key="dlq")
    finally:
        await ch.close()
        await conn.close()


async def consume(handler: Callable[[dict[str, Any], int], Awaitable[None]]) -> None:
    conn, ch, _, q, _ = await ensure_topology()
    async with q.iterator() as it:
        async for msg in it:
            retry = int((msg.headers or {}).get("x-retry-count", 0))
            async with msg.process(requeue=False):
                payload = json.loads(msg.body.decode("utf-8"))
                await handler(payload, retry)

