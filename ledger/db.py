import os

from sqlalchemy import create_engine, event
from sqlalchemy.orm import sessionmaker

from .models import Base

# Postgres in production / CI, e.g. postgresql+psycopg://ledger:ledger@localhost:5432/ledger
# Falls back to a local SQLite file so the project runs with zero setup.
DATABASE_URL = os.environ.get("DATABASE_URL", "sqlite:///./ledger.db")


def make_engine(url: str = DATABASE_URL):
    if url.startswith("sqlite"):
        engine = create_engine(url, connect_args={"check_same_thread": False, "timeout": 30})

        @event.listens_for(engine, "connect")
        def _sqlite_pragmas(conn, _):
            # SQLite ignores FOR UPDATE; BEGIN IMMEDIATE takes the write lock up
            # front so concurrent writers queue instead of failing mid-transaction.
            conn.isolation_level = None
            conn.execute("PRAGMA foreign_keys=ON")
            conn.execute("PRAGMA journal_mode=WAL")

        @event.listens_for(engine, "begin")
        def _sqlite_begin(conn):
            conn.exec_driver_sql("BEGIN IMMEDIATE")

        return engine
    return create_engine(url, pool_size=20, max_overflow=20, pool_pre_ping=True)


engine = make_engine()
SessionLocal = sessionmaker(bind=engine, expire_on_commit=False)


def init_db(eng=None) -> None:
    Base.metadata.create_all(eng or engine)
