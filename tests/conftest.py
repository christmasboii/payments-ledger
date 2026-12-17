import os
import tempfile

# Must be set before the app is imported. CI sets DATABASE_URL to Postgres;
# locally the tests use a throwaway SQLite file.
if "DATABASE_URL" not in os.environ:
    os.environ["DATABASE_URL"] = "sqlite:///" + os.path.join(tempfile.mkdtemp(), "test.db")

import pytest
from fastapi.testclient import TestClient

from ledger.db import engine
from ledger.models import Base


@pytest.fixture(autouse=True)
def fresh_db():
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    yield


@pytest.fixture
def client():
    from ledger.api import app

    with TestClient(app) as c:
        yield c


@pytest.fixture
def make_account(client):
    def _make(name="acc", currency="INR", allow_negative=False):
        r = client.post("/accounts", json={"name": name, "currency": currency, "allow_negative": allow_negative})
        assert r.status_code == 201, r.text
        return r.json()["id"]

    return _make


@pytest.fixture
def funded(client, make_account):
    """Return (bank, alice, bob) where alice has been funded with 10,000."""
    bank = make_account("bank settlement", allow_negative=True)
    alice = make_account("alice")
    bob = make_account("bob")
    r = client.post("/transfers", json={"source_account_id": bank, "destination_account_id": alice,
                                        "amount": 10_000, "currency": "INR"})
    assert r.status_code == 201, r.text
    return bank, alice, bob
