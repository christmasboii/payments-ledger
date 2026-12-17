from datetime import datetime

from pydantic import BaseModel, Field, field_validator


class AccountCreate(BaseModel):
    name: str = Field(min_length=1, max_length=200)
    currency: str = Field(min_length=3, max_length=3, examples=["INR"])
    allow_negative: bool = False

    @field_validator("currency")
    @classmethod
    def upper(cls, v: str) -> str:
        return v.upper()


class AccountOut(BaseModel):
    id: str
    name: str
    currency: str
    balance: int
    allow_negative: bool
    created_at: datetime


class TransferCreate(BaseModel):
    source_account_id: str
    destination_account_id: str
    amount: int = Field(gt=0, description="Amount in minor units (e.g. paise)")
    currency: str = Field(min_length=3, max_length=3)
    description: str | None = Field(default=None, max_length=500)

    @field_validator("currency")
    @classmethod
    def upper(cls, v: str) -> str:
        return v.upper()


class PostingOut(BaseModel):
    seq: int
    account_id: str
    amount: int
    balance_after: int


class TransferOut(BaseModel):
    id: str
    kind: str
    description: str | None
    reverses_id: str | None
    created_at: datetime
    postings: list[PostingOut]


class StatementLine(BaseModel):
    seq: int
    entry_id: str
    amount: int
    balance_after: int
    created_at: datetime


class Statement(BaseModel):
    account_id: str
    lines: list[StatementLine]
    next_cursor: int | None


class ReconcileReport(BaseModel):
    ok: bool
    total_postings_sum: int
    unbalanced_entries: list[str]
    drifted_accounts: list[str]
