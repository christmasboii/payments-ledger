"""Hammer the ledger from many threads and check that money is conserved.

Without row locks, two threads can both read balance=100, both subtract 80
and both write 20: 160 left the account but only 80 was deducted. These tests
fail on such a bug and pass with SELECT ... FOR UPDATE (Postgres) or
BEGIN IMMEDIATE (SQLite).
"""
import random
from concurrent.futures import ThreadPoolExecutor

from ledger import service
from ledger.db import SessionLocal
from ledger.models import Account


def _accounts(n, start_balance):
    with SessionLocal() as db:
        bank = Account(name="bank", currency="INR", balance=0, allow_negative=True)
        db.add(bank)
        db.flush()
        ids = []
        for i in range(n):
            acc = Account(name=f"user{i}", currency="INR", balance=0)
            db.add(acc)
            db.flush()
            ids.append(acc.id)
        db.commit()
        for acc_id in ids:
            service.create_transfer(db, bank.id, acc_id, start_balance, "INR", "seed")
        db.commit()
        return ids


def _worker(ids, seed, n_ops):
    rng = random.Random(seed)
    ok = rejected = 0
    for _ in range(n_ops):
        src, dst = rng.sample(ids, 2)
        with SessionLocal() as db:
            try:
                service.create_transfer(db, src, dst, rng.randint(1, 400), "INR", None)
                db.commit()
                ok += 1
            except service.InsufficientFunds:
                db.rollback()
                rejected += 1
    return ok, rejected


def test_random_concurrent_transfers_conserve_money():
    ids = _accounts(6, 1_000)
    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(lambda s: _worker(ids, s, 60), range(8)))
    assert sum(ok for ok, _ in results) > 0
    with SessionLocal() as db:
        balances = [db.get(Account, i).balance for i in ids]
        assert all(b >= 0 for b in balances)
        assert sum(balances) == 6 * 1_000
        assert service.reconcile(db)["ok"]


def test_concurrent_drain_of_one_account_never_overdraws():
    ids = _accounts(2, 1_000)
    src, dst = ids

    def spend(_):
        with SessionLocal() as db:
            try:
                service.create_transfer(db, src, dst, 100, "INR", None)
                db.commit()
                return 1
            except service.InsufficientFunds:
                db.rollback()
                return 0

    with ThreadPoolExecutor(max_workers=16) as pool:
        successes = sum(pool.map(spend, range(40)))
    assert successes == 10  # exactly 1,000 / 100
    with SessionLocal() as db:
        assert db.get(Account, src).balance == 0


def test_opposite_direction_transfers_do_not_deadlock():
    a, b = _accounts(2, 10_000)

    def flip(i):
        src, dst = (a, b) if i % 2 else (b, a)
        with SessionLocal() as db:
            service.create_transfer(db, src, dst, 1, "INR", None)
            db.commit()

    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(flip, range(200)))
    with SessionLocal() as db:
        assert db.get(Account, a).balance + db.get(Account, b).balance == 20_000
