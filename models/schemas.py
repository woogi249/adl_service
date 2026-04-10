from __future__ import annotations

from pydantic import BaseModel


class SymbolMeta(BaseModel):
    symbol: str
    launch_time: float
    is_new_listing: bool


class PoolStatus(BaseModel):
    pool_index: int
    balance: float
    high_8h: float
    drawdown_pct: float
    symbols_count: int
    adl_warning: bool


class InsuranceFundStatus(BaseModel):
    coin: str
    total_balance: float
    total_high_8h: float
    total_drawdown_pct: float
    adl_warning: bool
    warning_pools: list[PoolStatus]
    timestamp: float


class PoolDetail(BaseModel):
    pool_hash: str
    balance: float
    high_8h: float
    drawdown_pct: float
    symbols_count: int
    symbols: list[str]


class ADLTickerPayload(BaseModel):
    symbol: str
    last_price: float
    mark_price: float
    index_price: float
    mark_last_gap_pct: float
    funding_rate: float
    open_interest: float
    volume_24h: float
    is_new_listing: bool
    is_fake_gap: bool
    is_candidate: bool
    candidate_score: int
    pool_balance: float | None = None
    pool_drawdown_pct: float | None = None
    binance_oi_change_pct: float | None = None
    binance_volume_change_pct: float | None = None
    timestamp: float


class ADLBroadcast(BaseModel):
    type: str = "adl_update"
    ts: float
    insurance_fund: InsuranceFundStatus | None = None
    tickers: list[ADLTickerPayload]
