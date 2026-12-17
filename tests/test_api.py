import httpx

from ledger import webhooks
from ledger.db import SessionLocal
from ledger.models import OutboxEvent


def balance(client, acc):
    return client.get(f"/accounts/{acc}").json()["balance"]


def transfer(client, src, dst, amount, key=None, currency="INR"):
    headers = {"Idempotency-Key": key} if key else {}
    return client.post("/transfers", headers=headers, json={
        "source_account_id": src, "destination_account_id": dst, "amount": amount, "currency": currency})


def test_transfer_moves_money_and_balances(client, funded):
    bank, alice, bob = funded
    r = transfer(client, alice, bob, 2_500)
    assert r.status_code == 201
    entry = r.json()
    assert sum(p["amount"] for p in entry["postings"]) == 0  # double entry
    assert balance(client, alice) == 7_500
    assert balance(client, bob) == 2_500
    assert balance(client, bank) == -10_000


def test_insufficient_funds_is_rejected_and_nothing_changes(client, funded):
    _, alice, bob = funded
    r = transfer(client, alice, bob, 10_001)
    assert r.status_code == 422
    assert balance(client, alice) == 10_000
    assert balance(client, bob) == 0


def test_validation_errors(client, funded, make_account):
    _, alice, bob = funded
    usd = make_account("usd", currency="USD")
    assert transfer(client, alice, alice, 1).status_code == 400
    assert transfer(client, alice, usd, 1).status_code == 400
    assert transfer(client, alice, bob, 0).status_code == 422
    assert transfer(client, alice, "nope", 1).status_code == 404


def test_idempotency_key_prevents_double_charge(client, funded):
    _, alice, bob = funded
    first = transfer(client, alice, bob, 1_000, key="order-42")
    retry = transfer(client, alice, bob, 1_000, key="order-42")
    assert first.status_code == retry.status_code == 201
    assert retry.json()["id"] == first.json()["id"]
    assert retry.headers.get("Idempotent-Replay") == "true"
    assert balance(client, alice) == 9_000  # charged once


def test_idempotency_key_reuse_with_different_body_is_rejected(client, funded):
    _, alice, bob = funded
    transfer(client, alice, bob, 1_000, key="k1")
    assert transfer(client, alice, bob, 2_000, key="k1").status_code == 422


def test_failed_request_is_not_cached(client, funded):
    bank, alice, bob = funded
    assert transfer(client, bob, alice, 500, key="k2").status_code == 422  # bob is empty
    transfer(client, bank, bob, 500)
    assert transfer(client, bob, alice, 500, key="k2").status_code == 201


def test_reversal_restores_balances_once(client, funded):
    _, alice, bob = funded
    tid = transfer(client, alice, bob, 3_000).json()["id"]
    r = client.post(f"/transfers/{tid}/reverse")
    assert r.status_code == 201 and r.json()["reverses_id"] == tid
    assert balance(client, alice) == 10_000 and balance(client, bob) == 0
    assert client.post(f"/transfers/{tid}/reverse").status_code == 409


def test_reversal_fails_if_money_already_spent(client, funded, make_account):
    _, alice, bob = funded
    carol = make_account("carol")
    tid = transfer(client, alice, bob, 3_000).json()["id"]
    transfer(client, bob, carol, 3_000)
    assert client.post(f"/transfers/{tid}/reverse").status_code == 422


def test_statement_cursor_pagination(client, funded):
    _, alice, bob = funded
    for i in range(7):
        transfer(client, alice, bob, 100 + i)
    seen, cursor = [], None
    while True:
        params = {"limit": 3} | ({"cursor": cursor} if cursor else {})
        page = client.get(f"/accounts/{bob}/statement", params=params).json()
        seen += [line["amount"] for line in page["lines"]]
        cursor = page["next_cursor"]
        if cursor is None:
            break
    assert seen == [100 + i for i in range(7)]


def test_reconcile_reports_ok(client, funded):
    _, alice, bob = funded
    transfer(client, alice, bob, 1)
    report = client.get("/reconcile").json()
    assert report["ok"] and report["total_postings_sum"] == 0


def test_webhook_outbox_signs_retries_and_delivers(client, funded, monkeypatch):
    calls = []

    def handler(request: httpx.Request):
        calls.append(request)
        if len(calls) == 1:
            return httpx.Response(500)  # first delivery fails
        ts = request.headers["X-Ledger-Timestamp"]
        assert request.headers["X-Ledger-Signature"] == webhooks.sign("s3cret", ts, request.content)
        return httpx.Response(200)

    http = httpx.Client(transport=httpx.MockTransport(handler))
    # One event exists from the funding transfer.
    assert webhooks.dispatch_once(http, "https://example.test/hook", "s3cret") == 0
    with SessionLocal() as db:
        ev = db.query(OutboxEvent).one()
        assert ev.attempts == 1 and not ev.delivered
        ev.next_attempt_at = ev.created_at  # make it due now instead of waiting for backoff
        db.commit()
    assert webhooks.dispatch_once(http, "https://example.test/hook", "s3cret") == 1
    with SessionLocal() as db:
        assert db.query(OutboxEvent).one().delivered
