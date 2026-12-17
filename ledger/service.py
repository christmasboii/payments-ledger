"""Core ledger operations. All money movement goes through `_post_entry`."""
from __future__ import annotations

import json

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from .models import Account, JournalEntry, OutboxEvent, Posting


class LedgerError(Exception):
    status_code = 400

    def __init__(self, message: str):
        super().__init__(message)
        self.message = message


class NotFound(LedgerError):
    status_code = 404


class Conflict(LedgerError):
    status_code = 409


class InsufficientFunds(LedgerError):
    status_code = 422


def _lock_accounts(db: Session, ids: list[str]) -> dict[str, Account]:
    """Lock the rows of every account a transfer touches.

    SELECT ... FOR UPDATE makes concurrent transfers on the same account wait
    for each other, so two withdrawals cannot both read balance=100 and both
    succeed (a "lost update"). Locks are taken in sorted-id order: if
    transfer A->B and transfer B->A each locked their own source first, they
    could wait on each other forever (deadlock). A global order prevents that.
    """
    unique = sorted(set(ids))
    rows = db.execute(
        select(Account).where(Account.id.in_(unique)).order_by(Account.id).with_for_update()
    ).scalars().all()
    found = {a.id: a for a in rows}
    missing = [i for i in unique if i not in found]
    if missing:
        raise NotFound(f"account not found: {missing[0]}")
    return found


def _post_entry(
    db: Session,
    legs: list[tuple[str, int]],
    kind: str,
    description: str | None = None,
    reverses_id: str | None = None,
) -> JournalEntry:
    if sum(amount for _, amount in legs) != 0:
        raise LedgerError("entry does not balance")  # the double-entry invariant
    accounts = _lock_accounts(db, [acc for acc, _ in legs])
    currencies = {a.currency for a in accounts.values()}
    if len(currencies) != 1:
        raise LedgerError("all accounts in an entry must share one currency")

    entry = JournalEntry(kind=kind, description=description, reverses_id=reverses_id)
    db.add(entry)
    db.flush()
    for account_id, amount in legs:
        acc = accounts[account_id]
        new_balance = acc.balance + amount
        if new_balance < 0 and not acc.allow_negative:
            raise InsufficientFunds(f"insufficient funds in account {acc.id}")
        acc.balance = new_balance
        db.add(Posting(entry_id=entry.id, account_id=acc.id, amount=amount, balance_after=new_balance))
    db.flush()
    db.refresh(entry)
    return entry


def entry_to_dict(entry: JournalEntry) -> dict:
    return {
        "id": entry.id,
        "kind": entry.kind,
        "description": entry.description,
        "reverses_id": entry.reverses_id,
        "created_at": entry.created_at.isoformat(),
        "postings": [
            {"seq": p.seq, "account_id": p.account_id, "amount": p.amount, "balance_after": p.balance_after}
            for p in entry.postings
        ],
    }


def _enqueue_event(db: Session, event_type: str, payload: dict) -> None:
    db.add(OutboxEvent(event_type=event_type, payload=json.dumps(payload)))


def create_transfer(db: Session, src: str, dst: str, amount: int, currency: str, description: str | None):
    if src == dst:
        raise LedgerError("source and destination must differ")
    accounts = _lock_accounts(db, [src, dst])
    for acc in accounts.values():
        if acc.currency != currency:
            raise LedgerError(f"account {acc.id} is in {acc.currency}, not {currency}")
    entry = _post_entry(db, [(src, -amount), (dst, amount)], "transfer", description)
    _enqueue_event(db, "transfer.created", entry_to_dict(entry))
    return entry


def reverse_transfer(db: Session, entry_id: str) -> JournalEntry:
    """Ledgers are append-only: a mistake is undone by a new, opposite entry,
    never by deleting rows. That keeps a complete audit trail."""
    original = db.get(JournalEntry, entry_id)
    if original is None:
        raise NotFound("transfer not found")
    if original.kind != "transfer":
        raise LedgerError("only transfers can be reversed")
    already = db.execute(select(JournalEntry).where(JournalEntry.reverses_id == entry_id)).scalar_one_or_none()
    if already is not None:
        raise Conflict("transfer already reversed")
    legs = [(p.account_id, -p.amount) for p in original.postings]
    entry = _post_entry(db, legs, "reversal", f"reversal of {entry_id}", reverses_id=entry_id)
    _enqueue_event(db, "transfer.reversed", entry_to_dict(entry))
    return entry


def statement(db: Session, account_id: str, after: int | None, limit: int):
    """Keyset (cursor) pagination: `WHERE seq > cursor ORDER BY seq LIMIT n`
    uses the (account_id, seq) index and stays fast on page 10,000, unlike
    OFFSET which has to scan and discard every earlier row."""
    if db.get(Account, account_id) is None:
        raise NotFound("account not found")
    q = select(Posting).where(Posting.account_id == account_id)
    if after is not None:
        q = q.where(Posting.seq > after)
    rows = db.execute(q.order_by(Posting.seq).limit(limit + 1)).scalars().all()
    next_cursor = rows[limit - 1].seq if len(rows) > limit else None
    return rows[:limit], next_cursor


def reconcile(db: Session) -> dict:
    total = db.execute(select(func.coalesce(func.sum(Posting.amount), 0))).scalar_one()
    unbalanced = db.execute(
        select(Posting.entry_id).group_by(Posting.entry_id).having(func.sum(Posting.amount) != 0)
    ).scalars().all()
    sums = dict(
        db.execute(select(Posting.account_id, func.sum(Posting.amount)).group_by(Posting.account_id)).all()
    )
    drifted = [a.id for a in db.execute(select(Account)).scalars() if a.balance != sums.get(a.id, 0)]
    return {
        "ok": total == 0 and not unbalanced and not drifted,
        "total_postings_sum": int(total),
        "unbalanced_entries": list(unbalanced),
        "drifted_accounts": drifted,
    }
