from __future__ import annotations

import asyncio
import hashlib
import json
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import JSONResponse
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from . import service
from .db import SessionLocal, init_db
from .models import Account, IdempotencyKey, JournalEntry
from .schemas import (
    AccountCreate,
    AccountOut,
    ReconcileReport,
    Statement,
    StatementLine,
    TransferCreate,
    TransferOut,
)
from .webhooks import run_dispatcher


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    stop = asyncio.Event()
    task = asyncio.create_task(run_dispatcher(stop))
    yield
    stop.set()
    await task


app = FastAPI(title="Payments Ledger", version="1.0.0", lifespan=lifespan)


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


@app.exception_handler(service.LedgerError)
async def ledger_error(_: Request, exc: service.LedgerError):
    return JSONResponse(status_code=exc.status_code, content={"error": exc.message})


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/accounts", response_model=AccountOut, status_code=201)
def create_account(body: AccountCreate, db: Session = Depends(get_db)):
    acc = Account(name=body.name, currency=body.currency, allow_negative=body.allow_negative, balance=0)
    db.add(acc)
    db.commit()
    return acc


@app.get("/accounts/{account_id}", response_model=AccountOut)
def get_account(account_id: str, db: Session = Depends(get_db)):
    acc = db.get(Account, account_id)
    if acc is None:
        raise HTTPException(404, "account not found")
    return acc


@app.get("/accounts/{account_id}/statement", response_model=Statement)
def get_statement(
    account_id: str,
    cursor: int | None = Query(default=None, description="next_cursor from the previous page"),
    limit: int = Query(default=50, ge=1, le=500),
    db: Session = Depends(get_db),
):
    rows, next_cursor = service.statement(db, account_id, cursor, limit)
    lines = [StatementLine(seq=p.seq, entry_id=p.entry_id, amount=p.amount,
                           balance_after=p.balance_after, created_at=p.created_at) for p in rows]
    return Statement(account_id=account_id, lines=lines, next_cursor=next_cursor)


def _idempotent(db: Session, key: str | None, request_fingerprint: str, work):
    """Run `work(db)` at most once per Idempotency-Key.

    The key row is inserted in the *same* transaction as the money movement.
    So either both commit or neither does: there is no window where the
    transfer happened but the key was not recorded. If two requests race with
    the same key, the database's primary-key constraint lets exactly one win;
    the loser rolls back and replays the winner's stored response.
    """
    if key is None:
        try:
            status, body = work(db)
            db.commit()
        except IntegrityError:
            db.rollback()
            raise service.Conflict("request conflicted with a concurrent change; retry")
        return JSONResponse(status_code=status, content=body)

    existing = db.get(IdempotencyKey, key)
    if existing is None:
        try:
            status, body = work(db)
            db.add(IdempotencyKey(key=key, request_hash=request_fingerprint,
                                  status_code=status, response_body=json.dumps(body)))
            db.commit()
            return JSONResponse(status_code=status, content=body)
        except IntegrityError:
            db.rollback()
            existing = db.get(IdempotencyKey, key)
            if existing is None:
                raise service.Conflict("request conflicted with a concurrent change; retry")
        except service.LedgerError:
            db.rollback()  # failed requests are not cached: the client may fix and retry
            raise
    if existing.request_hash != request_fingerprint:
        raise HTTPException(422, "Idempotency-Key was already used with a different request body")
    return JSONResponse(status_code=existing.status_code, content=json.loads(existing.response_body),
                        headers={"Idempotent-Replay": "true"})


def _fingerprint(path: str, payload: dict) -> str:
    return hashlib.sha256((path + json.dumps(payload, sort_keys=True)).encode()).hexdigest()


@app.post("/transfers", response_model=TransferOut, status_code=201)
def create_transfer(
    body: TransferCreate,
    db: Session = Depends(get_db),
    idempotency_key: str | None = Header(default=None, max_length=200),
):
    def work(session: Session):
        entry = service.create_transfer(session, body.source_account_id, body.destination_account_id,
                                        body.amount, body.currency, body.description)
        return 201, service.entry_to_dict(entry)

    return _idempotent(db, idempotency_key, _fingerprint("/transfers", body.model_dump()), work)


@app.get("/transfers/{entry_id}", response_model=TransferOut)
def get_transfer(entry_id: str, db: Session = Depends(get_db)):
    entry = db.get(JournalEntry, entry_id)
    if entry is None:
        raise HTTPException(404, "transfer not found")
    return service.entry_to_dict(entry)


@app.post("/transfers/{entry_id}/reverse", response_model=TransferOut, status_code=201)
def reverse_transfer(
    entry_id: str,
    db: Session = Depends(get_db),
    idempotency_key: str | None = Header(default=None, max_length=200),
):
    def work(session: Session):
        return 201, service.entry_to_dict(service.reverse_transfer(session, entry_id))

    return _idempotent(db, idempotency_key, _fingerprint(f"/transfers/{entry_id}/reverse", {}), work)


@app.get("/reconcile", response_model=ReconcileReport)
def reconcile(db: Session = Depends(get_db)):
    return service.reconcile(db)
