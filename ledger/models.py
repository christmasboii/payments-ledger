"""Database schema.

Double-entry bookkeeping: money is never created or destroyed inside the
ledger, only moved. Every transfer is one `JournalEntry` with two or more
`Posting` rows whose amounts sum to zero (debit one account, credit another).

`Account.balance` is a cached running total of that account's postings,
updated in the same database transaction as the postings themselves, so a
balance read is O(1) instead of summing history. `/reconcile` re-derives it
from the postings to prove the cache never drifted.
"""
from __future__ import annotations

import uuid
from datetime import datetime, timezone

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


def new_id() -> str:
    return str(uuid.uuid4())


def now() -> datetime:
    return datetime.now(timezone.utc)


class Base(DeclarativeBase):
    pass


class Account(Base):
    __tablename__ = "accounts"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    name: Mapped[str] = mapped_column(String(200))
    currency: Mapped[str] = mapped_column(String(3))
    # Stored in minor units (paise, cents) as an integer: never use floats for money.
    balance: Mapped[int] = mapped_column(BigInteger, default=0)
    # External/system accounts (e.g. "bank settlement") may go negative: money
    # entering the ledger from outside is a debit on such an account.
    allow_negative: Mapped[bool] = mapped_column(Boolean, default=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=now)

    __table_args__ = (
        CheckConstraint("allow_negative OR balance >= 0", name="balance_non_negative"),
    )


class JournalEntry(Base):
    __tablename__ = "journal_entries"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    kind: Mapped[str] = mapped_column(String(20))  # transfer | reversal
    description: Mapped[str | None] = mapped_column(String(500), nullable=True)
    reverses_id: Mapped[str | None] = mapped_column(
        ForeignKey("journal_entries.id"), nullable=True, unique=True
    )
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=now)

    postings: Mapped[list[Posting]] = relationship(back_populates="entry", order_by="Posting.seq")


class Posting(Base):
    __tablename__ = "postings"

    # Auto-increment gives a stable global order for cursor pagination.
    seq: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    entry_id: Mapped[str] = mapped_column(ForeignKey("journal_entries.id"))
    account_id: Mapped[str] = mapped_column(ForeignKey("accounts.id"))
    amount: Mapped[int] = mapped_column(BigInteger)  # + credit, - debit
    balance_after: Mapped[int] = mapped_column(BigInteger)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=now)

    entry: Mapped[JournalEntry] = relationship(back_populates="postings")

    __table_args__ = (Index("ix_postings_account_seq", "account_id", "seq"),)


class IdempotencyKey(Base):
    """Remembers the response to each client-supplied Idempotency-Key.

    If the network drops after we commit a transfer but before the client
    sees the reply, the client retries with the same key and gets the original
    response back instead of paying twice.
    """

    __tablename__ = "idempotency_keys"

    key: Mapped[str] = mapped_column(String(200), primary_key=True)
    request_hash: Mapped[str] = mapped_column(String(64))
    status_code: Mapped[int] = mapped_column(Integer)
    response_body: Mapped[str] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=now)


class OutboxEvent(Base):
    """Transactional outbox for webhooks.

    The event row is written in the same DB transaction as the transfer, so
    "transfer committed" and "webhook will be sent" can never disagree. A
    background dispatcher delivers pending rows and retries with backoff.
    """

    __tablename__ = "outbox_events"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    event_type: Mapped[str] = mapped_column(String(50))
    payload: Mapped[str] = mapped_column(Text)
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    delivered: Mapped[bool] = mapped_column(Boolean, default=False)
    next_attempt_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=now)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=now)

    __table_args__ = (Index("ix_outbox_pending", "delivered", "next_attempt_at"),)
