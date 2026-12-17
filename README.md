# Payments Ledger Service

A double-entry payments ledger API in Python (FastAPI, SQLAlchemy 2,
PostgreSQL) with the guarantees a real payments backend needs:

- **No money created or lost:** every transfer is a balanced journal entry;
  `/reconcile` proves the books balance and cached balances never drifted
- **No double charges:** `Idempotency-Key` header, stored atomically with the
  transfer, so client retries are safe even if the network dies mid-request
- **No overdrafts under concurrency:** row-level locks (`SELECT … FOR UPDATE`)
  taken in a fixed order, so there are no lost updates and no deadlocks
- **Reliable webhooks:** transactional outbox, HMAC-SHA256 signatures,
  exponential-backoff retries, safe to run several dispatchers
- **Append-only history:** reversals create opposite entries; nothing is
  ever deleted or edited
- Cursor-paginated account statements, Docker Compose stack, CI against both
  SQLite and real Postgres

## Quick start

```bash
docker compose up --build          # API on :8000, Postgres on :5432
# or, with no Docker (uses SQLite):
python -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
uvicorn ledger.api:app --reload
```

Interactive API docs: http://localhost:8000/docs

```bash
# a settlement account that money enters from (may go negative), and two users
curl -s -XPOST localhost:8000/accounts -H 'content-type: application/json' \
     -d '{"name":"bank","currency":"INR","allow_negative":true}'
curl -s -XPOST localhost:8000/accounts -H 'content-type: application/json' -d '{"name":"alice","currency":"INR"}'

# move ₹250.00 (amounts are in paise). Retrying with the same key is safe.
curl -s -XPOST localhost:8000/transfers -H 'content-type: application/json' \
     -H 'Idempotency-Key: order-1001' \
     -d '{"source_account_id":"<bank>","destination_account_id":"<alice>","amount":25000,"currency":"INR"}'
```

| Method | Path | |
|---|---|---|
| POST | `/accounts` | create an account |
| GET | `/accounts/{id}` | balance |
| GET | `/accounts/{id}/statement?cursor=&limit=` | paginated history |
| POST | `/transfers` | move money (`Idempotency-Key` supported) |
| GET | `/transfers/{id}` | a journal entry and its postings |
| POST | `/transfers/{id}/reverse` | undo with an opposite entry |
| GET | `/reconcile` | integrity check of the whole ledger |

Configuration comes from environment variables (see `.env.example`):
`DATABASE_URL`, `WEBHOOK_URL`, `WEBHOOK_SECRET`. Secrets are never committed.

## Tests

```bash
pytest -q                                  # SQLite
DATABASE_URL=postgresql+psycopg://... pytest -q   # Postgres (CI runs both)
```

14 tests, including three concurrency tests that run hundreds of transfers
from 8–16 threads and assert: total money is conserved, no balance goes
negative, an account with ₹1,000 allows exactly ten ₹100 withdrawals out of 40
simultaneous attempts, and opposite-direction transfers never deadlock.

## Layout

```
ledger/models.py    schema: accounts, journal entries, postings, idempotency keys, outbox
ledger/service.py   all money movement, locking, reversals, statements, reconciliation
ledger/api.py       FastAPI routes + idempotency handling
ledger/webhooks.py  outbox dispatcher, HMAC signing, backoff
ledger/db.py        engine setup (Postgres or SQLite)
tests/              API tests and concurrency tests
```

---

## Study guide: the ideas behind it

### Double-entry bookkeeping

Every movement is recorded twice: a debit on one account and an equal credit
on another, so each journal entry sums to zero. Money that enters from the
outside world comes *from* a settlement account that is allowed to go
negative (it represents what the bank owes the ledger). Consequence: the sum
of every posting ever written is always exactly 0. If it isn't, there is a
bug, and `/reconcile` would catch it.

**Why store balances at all?** Summing all postings on every read is O(history).
We keep `accounts.balance` as a cache, updated in the *same* transaction as
the postings, and each posting stores `balance_after` for statements.

**Why integers?** Floating point can't represent 0.1 exactly. Money is stored
in minor units (paise) as `BIGINT`.

### Race conditions and row locks

The classic bug: two requests both read Alice's balance (₹100), both check
"≥ ₹80?", both write ₹20. ₹160 left, ₹80 was deducted. This is a **lost
update**.

Fix: inside the transaction, `SELECT … FROM accounts WHERE id IN (…) FOR
UPDATE`. The second request blocks until the first commits, then sees the new
balance. A database `CHECK (allow_negative OR balance >= 0)` is a last line of
defence.

**Deadlocks:** transfer A→B locks A then B; transfer B→A locks B then A. Each
waits for the other forever. Fix: always lock in the same global order
(sorted account id). `test_opposite_direction_transfers_do_not_deadlock`
checks this.

Alternatives to discuss: optimistic concurrency (a `version` column, retry on
conflict; better when contention is low), `SERIALIZABLE` isolation (database
detects conflicts, client retries), or a single-writer queue per account.

### Idempotency keys

Networks fail *after* the server commits but *before* the client hears back.
The client must retry, but a retry must not pay twice. The client sends a
unique `Idempotency-Key`; we store the key and the response **in the same
transaction** as the transfer:

- key unseen → do the transfer, save key + response, commit together
- key seen, same request body → return the saved response (`Idempotent-Replay: true`)
- key seen, different body → `422` (client bug)
- two identical requests at the same instant → both try to insert the key;
  the primary key lets one commit, the other rolls back its transfer and
  replays the winner's response
- failed requests (e.g. insufficient funds) are not saved, so the client can
  top up and retry with the same key

This is the same model Stripe's API uses.

### Transactional outbox for webhooks

Naive approach: commit the transfer, then call the webhook. If the process
crashes between the two, the customer is never notified; if you call first and
the commit fails, you notified them of something that didn't happen. The
**outbox pattern** writes the event into an `outbox_events` table in the same
transaction, and a background dispatcher delivers it later:

- `FOR UPDATE SKIP LOCKED` lets several dispatcher processes share the work
  without sending the same event twice at once
- failures retry with **exponential backoff** (2 s, 4 s, 8 s … capped at 10 min)
- delivery is **at-least-once**; receivers deduplicate using `X-Ledger-Event-Id`
- the body and a timestamp are signed with **HMAC-SHA256** using a shared
  secret, so receivers can verify authenticity and reject replays

### Cursor pagination

`OFFSET 100000 LIMIT 50` makes the database walk past 100,000 rows. Keyset
pagination (`WHERE seq > :cursor ORDER BY seq LIMIT 50`) jumps straight there
using the `(account_id, seq)` index, and pages don't shift when new rows are
inserted.

### Ideas for extension

Multi-currency with FX accounts · holds/authorisations (reserve now, capture
later) · Alembic migrations · rate limiting per API key · OpenTelemetry tracing
· partitioning `postings` by month.
