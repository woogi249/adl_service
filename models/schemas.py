from __future__ import annotations

from pydantic import BaseModel


class SymbolMeta(BaseModel):
    symbol: str
    launch_time: float
    is_new_listing: bool


class ADLTickerPayload(BaseModel):
    symbol: str
    last_price: float
    mark_price: float
    index_price: float
    high_8h: float
    drawdown_pct: float
    mark_last_gap_pct: float
    funding_rate: float
    open_interest: float
    volume_24h: float
    is_new_listing: bool
    adl_warning: bool
    is_fake_gap: bool
    is_candidate: bool
    candidate_score: int
    binance_oi_change_pct: float | None = None
    binance_volume_change_pct: float | None = None
    timestamp: float


class ADLBroadcast(BaseModel):
    type: str = "adl_update"
    ts: float
    tickers: list[ADLTickerPayload]
