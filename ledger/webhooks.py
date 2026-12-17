"""Webhook delivery from the transactional outbox.

Delivery is *at-least-once*: if we crash after the receiver got the event but
before we mark it delivered, it will be sent again. Receivers deduplicate by
the `X-Ledger-Event-Id` header. Each request is signed with HMAC-SHA256 so the
receiver can verify it really came from us and was not tampered with.
"""
from __future__ import annotations

import asyncio
import hashlib
import hmac
import logging
import os
import time
from datetime import datetime, timedelta, timezone

import httpx
from sqlalchemy import select

from .db import SessionLocal
from .models import OutboxEvent

log = logging.getLogger("ledger.webhooks")

WEBHOOK_URL = os.environ.get("WEBHOOK_URL")  # where to deliver; unset = keep events in the outbox
WEBHOOK_SECRET = os.environ.get("WEBHOOK_SECRET", "")  # never commit this; set it in the environment
MAX_ATTEMPTS = 8


def sign(secret: str, timestamp: str, body: bytes) -> str:
    # Signing the timestamp too lets receivers reject replays of old requests.
    return hmac.new(secret.encode(), timestamp.encode() + b"." + body, hashlib.sha256).hexdigest()


def backoff(attempts: int) -> timedelta:
    # 2, 4, 8, ... seconds, capped at 10 minutes.
    return timedelta(seconds=min(2 ** attempts, 600))


def dispatch_once(client: httpx.Client, url: str, secret: str, batch: int = 50) -> int:
    """Deliver up to `batch` due events. Returns how many were delivered."""
    delivered = 0
    with SessionLocal() as db:
        now = datetime.now(timezone.utc)
        events = db.execute(
            select(OutboxEvent)
            .where(OutboxEvent.delivered.is_(False), OutboxEvent.next_attempt_at <= now,
                   OutboxEvent.attempts < MAX_ATTEMPTS)
            .order_by(OutboxEvent.id)
            .limit(batch)
            .with_for_update(skip_locked=True)  # several dispatchers can run without double-sending
        ).scalars().all()
        for ev in events:
            body = ev.payload.encode()
            ts = str(int(time.time()))
            headers = {
                "Content-Type": "application/json",
                "X-Ledger-Event-Id": str(ev.id),
                "X-Ledger-Event-Type": ev.event_type,
                "X-Ledger-Timestamp": ts,
                "X-Ledger-Signature": sign(secret, ts, body),
            }
            ev.attempts += 1
            try:
                r = client.post(url, content=body, headers=headers, timeout=5.0)
                r.raise_for_status()
                ev.delivered = True
                ev.last_error = None
                delivered += 1
            except httpx.HTTPError as exc:
                ev.last_error = str(exc)[:500]
                ev.next_attempt_at = datetime.now(timezone.utc) + backoff(ev.attempts)
        db.commit()
    return delivered


async def run_dispatcher(stop: asyncio.Event, interval: float = 1.0) -> None:
    if not WEBHOOK_URL:
        log.info("WEBHOOK_URL not set; webhook dispatcher idle")
        return
    with httpx.Client() as client:
        while not stop.is_set():
            try:
                await asyncio.to_thread(dispatch_once, client, WEBHOOK_URL, WEBHOOK_SECRET)
            except Exception:  # keep the loop alive; errors are logged per event
                log.exception("dispatcher iteration failed")
            try:
                await asyncio.wait_for(stop.wait(), timeout=interval)
            except asyncio.TimeoutError:
                pass
