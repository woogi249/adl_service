"""Bybit ADL Insurance Fund Drawdown / Fake-Gap Detection Pipeline.

Monitors Bybit insurance fund pools (per-pool 8h drawdown tracking),
tracks per-symbol risk signals via WebSocket, and cross-references Binance
for fake-gap detection.

Bybit insurance fund structure (Dec 2025+):
- New Listing Pool: min $8M, first 30 days, 30% ADL threshold
- Portfolio Pool: $2-4M, up to 9 contracts, 30% ADL threshold
- Main Pool: largest pool, mature contracts, 30% ADL threshold
"""

from __future__ import annotations

import asyncio
import hashlib  # SHA256 for stable pool key generation
import json
import logging
import re
import time
from typing import Any

import httpx
import redis.asyncio as aioredis
import websockets

from config import get_settings
from models.schemas import (
    ADLBroadcast,
    ADLTickerPayload,
    InsuranceFundStatus,
    PoolStatus,
    SymbolMeta,
)

logger = logging.getLogger("adl_pipeline")
settings = get_settings()

_pipeline_instance: ADLPipeline | None = None

BYBIT_WS_URL = "wss://stream.bybit.com/v5/public/linear"
BYBIT_REST_INSTRUMENTS = "https://api.bybit.com/v5/market/instruments-info"
BYBIT_INSURANCE_URL = "https://api.bybit.com/v5/market/insurance"
BINANCE_OI_URL = "https://fapi.binance.com/fapi/v1/openInterest"
BINANCE_TICKER_URL = "https://fapi.binance.com/fapi/v1/ticker/24hr"

EIGHT_HOURS = 8 * 3600
NEW_LISTING_SECONDS = settings.adl_new_listing_days * 86400
SUBSCRIBE_BATCH = 10
SNAPSHOT_TTL = 60
HIGH8H_TTL = EIGHT_HOURS + 60
SMALL_POOL_THRESHOLD = 5_000_000  # $5M — pools below this are more vulnerable

_SYMBOL_RE = re.compile(r"^[A-Z0-9]+$")

_LUA_MAX_VALUE = """
local members = redis.call('ZRANGE', KEYS[1], 0, -1)
local mx = 0
for i = 1, #members do
    local p = tonumber(string.match(members[i], '^([^:]+)'))
    if p and p > mx then mx = p end
end
return tostring(mx)
"""


class SymbolRegistry:
    def __init__(self, http: httpx.AsyncClient) -> None:
        self._http = http
        self.symbols: dict[str, SymbolMeta] = {}

    async def refresh(self) -> None:
        cursor = ""
        all_symbols: dict[str, SymbolMeta] = {}
        now = time.time()

        while True:
            params: dict[str, Any] = {"category": "linear", "limit": 1000}
            if cursor:
                params["cursor"] = cursor

            resp = await self._http.get(BYBIT_REST_INSTRUMENTS, params=params)
            data = resp.json()

            if data.get("retCode") != 0:
                logger.error("Bybit instruments-info error: %s", data.get("retMsg"))
                break

            result = data.get("result", {})
            for item in result.get("list", []):
                if item.get("quoteCoin") != "USDT":
                    continue
                if item.get("status") != "Trading":
                    continue
                sym = item["symbol"]
                if "-" in sym:
                    continue
                if not _SYMBOL_RE.match(sym):
                    continue

                launch_ms = int(item.get("launchTime", "0"))
                launch_sec = launch_ms / 1000.0
                is_new = (now - launch_sec) < NEW_LISTING_SECONDS

                all_symbols[sym] = SymbolMeta(
                    symbol=sym,
                    launch_time=launch_sec,
                    is_new_listing=is_new,
                )

            cursor = result.get("nextPageCursor", "")
            if not cursor:
                break

        self.symbols = all_symbols
        logger.info("Symbol registry refreshed: %d USDT-linear symbols", len(all_symbols))


class ADLPipeline:
    def __init__(self) -> None:
        self._running = False
        self._http = httpx.AsyncClient(
            timeout=httpx.Timeout(10.0),
            limits=httpx.Limits(max_connections=10, max_keepalive_connections=5),
        )
        self._redis: aioredis.Redis | None = None
        self._registry = SymbolRegistry(self._http)
        # symbol -> {pool_index, balance, drawdown_pct}
        self._symbol_pool: dict[str, dict[str, Any]] = {}

    async def run(self) -> None:
        global _pipeline_instance
        _pipeline_instance = self
        self._running = True
        self._redis = aioredis.from_url(settings.redis_url, decode_responses=True)
        logger.info("ADL pipeline starting")

        await self._registry.refresh()
        await asyncio.gather(
            self._refresh_loop(),
            self._ws_loop(),
            self._insurance_poll_loop(),
        )

    def stop(self) -> None:
        self._running = False

    # ── Symbol registry refresh ──────────────────────────────────────

    async def _refresh_loop(self) -> None:
        while self._running:
            await asyncio.sleep(300)
            try:
                await self._registry.refresh()
            except Exception:
                logger.exception("Symbol registry refresh failed")

    # ── Insurance fund polling (per-pool) ────────────────────────────

    async def _insurance_poll_loop(self) -> None:
        while self._running:
            try:
                await self._poll_insurance_fund()
            except Exception:
                logger.exception("Insurance fund poll failed")
            await asyncio.sleep(settings.adl_insurance_poll_interval)

    async def _poll_insurance_fund(self) -> None:
        r = self._redis
        assert r is not None

        resp = await self._http.get(BYBIT_INSURANCE_URL, params={"coin": "USDT"})
        data = resp.json()

        if data.get("retCode") != 0:
            logger.error("Bybit insurance API error: %s", data.get("retMsg"))
            return

        pools = data.get("result", {}).get("list", [])
        if not pools:
            return

        now = time.time()
        cutoff = now - EIGHT_HOURS
        total_balance = 0.0
        total_high_8h = 0.0
        any_warning = False
        warning_pools: list[PoolStatus] = []
        new_symbol_pool: dict[str, dict[str, Any]] = {}
        all_pool_details: list[dict[str, Any]] = []

        for idx, pool in enumerate(pools):
            balance = float(pool.get("balance", "0"))
            if balance <= 0:
                continue

            symbols_str = pool.get("symbols", "")
            # Skip pools with expiring contracts (contain '-', e.g. BTCUSDT-29MAY26)
            if "-" in symbols_str:
                continue
            pool_symbols = sorted([s for s in symbols_str.split(",") if s and _SYMBOL_RE.match(s)])
            if not pool_symbols:
                continue

            total_balance += balance

            # Stable pool key: SHA256 hash of sorted symbols (immune to API order changes)
            pool_hash = hashlib.sha256(",".join(pool_symbols).encode()).hexdigest()[:16]
            zkey = f"adl:insurance:pool:{pool_hash}:high8h"
            member = f"{balance}:{now}"
            await r.zadd(zkey, {member: now})
            await r.zremrangebyscore(zkey, "-inf", cutoff)
            await r.expire(zkey, HIGH8H_TTL)

            result = await r.eval(_LUA_MAX_VALUE, 1, zkey)
            high_8h = max(float(result) if result else balance, balance)
            total_high_8h += high_8h

            drawdown_pct = (high_8h - balance) / high_8h * 100 if high_8h > 0 else 0.0
            pool_warning = drawdown_pct >= settings.adl_drawdown_threshold

            if pool_warning:
                any_warning = True

            # Map symbols to their pool info
            pool_info = {
                "pool_index": idx,
                "balance": round(balance, 2),
                "drawdown_pct": round(drawdown_pct, 4),
                "pool_hash": pool_hash,
            }
            for sym in pool_symbols:
                new_symbol_pool[sym] = pool_info

            all_pool_details.append({
                "pool_hash": pool_hash,
                "balance": round(balance, 2),
                "high_8h": round(high_8h, 2),
                "drawdown_pct": round(drawdown_pct, 4),
                "symbols_count": len(pool_symbols),
                "symbols": pool_symbols,
            })

            # Track pools with significant drawdown (>10%)
            if drawdown_pct > 10:
                warning_pools.append(PoolStatus(
                    pool_index=idx,
                    balance=round(balance, 2),
                    high_8h=round(high_8h, 2),
                    drawdown_pct=round(drawdown_pct, 4),
                    symbols_count=len(pool_symbols),
                    adl_warning=pool_warning,
                ))

        self._symbol_pool = new_symbol_pool

        total_drawdown = (total_high_8h - total_balance) / total_high_8h * 100 if total_high_8h > 0 else 0.0

        status = InsuranceFundStatus(
            coin="USDT",
            total_balance=round(total_balance, 2),
            total_high_8h=round(total_high_8h, 2),
            total_drawdown_pct=round(total_drawdown, 4),
            adl_warning=any_warning,
            warning_pools=warning_pools,
            timestamp=now,
        )

        await r.setex("adl:insurance:latest", 120, status.model_dump_json())
        await r.setex("adl:pools:latest", 120, json.dumps(all_pool_details))
        logger.info(
            "Insurance fund: %.2f (%d pools) / drawdown: %.4f%% / warning_pools: %d / adl: %s",
            total_balance, len(pools), total_drawdown, len(warning_pools), any_warning,
        )

        if any_warning:
            broadcast = ADLBroadcast(ts=now, insurance_fund=status, tickers=[])
            await r.publish("adl:broadcast", broadcast.model_dump_json())

    # ── Bybit WebSocket ──────────────────────────────────────────────

    async def _ws_loop(self) -> None:
        while self._running:
            try:
                await self._ws_session()
            except (websockets.ConnectionClosed, ConnectionError, OSError) as exc:
                logger.warning("Bybit WS disconnected (%s), reconnecting in 5s", exc)
                await asyncio.sleep(5)
            except Exception:
                logger.exception("Unexpected WS error, reconnecting in 10s")
                await asyncio.sleep(10)

    async def _ws_session(self) -> None:
        async with websockets.connect(BYBIT_WS_URL, ping_interval=20) as ws:
            logger.info("Bybit WS connected")
            await self._subscribe_all(ws)

            while self._running:
                raw = await asyncio.wait_for(ws.recv(), timeout=30)
                msg = json.loads(raw)

                topic = msg.get("topic", "")
                if not topic.startswith("tickers."):
                    continue

                data = msg.get("data")
                if data is not None:
                    await self._handle_tick(data)

    async def _subscribe_all(self, ws: websockets.WebSocketClientProtocol) -> None:
        symbols = list(self._registry.symbols.keys())
        for i in range(0, len(symbols), SUBSCRIBE_BATCH):
            batch = symbols[i : i + SUBSCRIBE_BATCH]
            args = [f"tickers.{s}" for s in batch]
            await ws.send(json.dumps({"op": "subscribe", "args": args}))
            await asyncio.sleep(0.05)
        logger.info("Subscribed to %d ticker streams", len(symbols))

    # ── Per-symbol tick handling ─────────────────────────────────────

    async def _handle_tick(self, data: dict[str, Any]) -> None:
        symbol = data.get("symbol", "")
        if not symbol or "-" in symbol or not _SYMBOL_RE.match(symbol):
            return

        raw_last = data.get("lastPrice")
        raw_mark = data.get("markPrice")
        raw_index = data.get("indexPrice")
        raw_funding = data.get("fundingRate")
        raw_oi = data.get("openInterest")
        raw_vol = data.get("turnover24h")

        r = self._redis
        assert r is not None

        cache_key = f"adl:latest:{symbol}"
        cached_raw = await r.get(cache_key)
        cached: dict[str, float] = {}
        if cached_raw:
            try:
                cached = json.loads(cached_raw)
            except json.JSONDecodeError:
                pass

        if raw_last is not None:
            cached["last"] = _float(raw_last)
        if raw_mark is not None:
            cached["mark"] = _float(raw_mark)
        if raw_index is not None:
            cached["index"] = _float(raw_index)
        if raw_funding is not None:
            cached["funding"] = _float(raw_funding) * 100
        if raw_oi is not None:
            cached["oi"] = _float(raw_oi)
        if raw_vol is not None:
            cached["vol"] = _float(raw_vol)

        await r.setex(cache_key, 600, json.dumps(cached))

        last_price = cached.get("last", 0.0)
        mark_price = cached.get("mark", 0.0)
        index_price = cached.get("index", 0.0)
        funding_rate = cached.get("funding", 0.0)
        open_interest = cached.get("oi", 0.0)
        volume_24h = cached.get("vol", 0.0)

        if last_price <= 0 or mark_price <= 0 or index_price <= 0:
            return

        now = time.time()

        mark_last_gap_pct = abs(mark_price - last_price) / last_price * 100 if last_price > 0 else 0.0

        meta = self._registry.symbols.get(symbol)
        is_new_listing = meta.is_new_listing if meta else False

        # ── fake gap detection ───────────────────────────────────────
        is_fake_gap = False
        binance_oi_change: float | None = None
        binance_vol_change: float | None = None

        if mark_last_gap_pct >= settings.adl_gap_threshold:
            cooldown_key = f"adl:gap_cd:{symbol}"
            if not await r.exists(cooldown_key):
                await r.set(cooldown_key, "1", ex=30)
                is_fake_gap, binance_oi_change, binance_vol_change = (
                    await self._check_fake_gap(symbol)
                )

        # ── pool info for this symbol ────────────────────────────────
        pool_info = self._symbol_pool.get(symbol)
        pool_balance: float | None = None
        pool_drawdown: float | None = None
        if pool_info:
            pool_balance = pool_info["balance"]
            pool_drawdown = pool_info["drawdown_pct"]

        # ── candidate score (Bybit-aligned) ──────────────────────────
        score = 0

        # Pool drawdown proximity (closer to 30% ADL = higher risk)
        if pool_drawdown is not None:
            if pool_drawdown >= 15:
                score += 3
            elif pool_drawdown >= 10:
                score += 2
            elif pool_drawdown >= 5:
                score += 1

        # Small pool vulnerability
        if pool_balance is not None and pool_balance < SMALL_POOL_THRESHOLD:
            score += 1

        # Extreme funding rate
        abs_funding = abs(funding_rate)
        if abs_funding >= 0.05:
            score += 2
        elif abs_funding >= 0.03:
            score += 1

        # Mark-last price gap
        if mark_last_gap_pct >= 1.0:
            score += 2
        elif 0.3 <= mark_last_gap_pct < 1.0:
            score += 1

        is_candidate = score >= 1

        if not (is_fake_gap or is_candidate):
            return

        # Load current insurance fund status for broadcast
        insurance_fund: InsuranceFundStatus | None = None
        ins_raw = await r.get("adl:insurance:latest")
        if ins_raw:
            try:
                insurance_fund = InsuranceFundStatus.model_validate_json(ins_raw)
            except Exception:
                pass

        payload = ADLTickerPayload(
            symbol=symbol,
            last_price=last_price,
            mark_price=mark_price,
            index_price=index_price,
            mark_last_gap_pct=round(mark_last_gap_pct, 2),
            funding_rate=round(funding_rate, 4),
            open_interest=round(open_interest, 2),
            volume_24h=round(volume_24h, 2),
            is_new_listing=is_new_listing,
            is_fake_gap=is_fake_gap,
            is_candidate=is_candidate,
            candidate_score=score,
            pool_balance=pool_balance,
            pool_drawdown_pct=round(pool_drawdown, 4) if pool_drawdown is not None else None,
            binance_oi_change_pct=round(binance_oi_change, 2) if binance_oi_change is not None else None,
            binance_volume_change_pct=round(binance_vol_change, 2) if binance_vol_change is not None else None,
            timestamp=now,
        )

        broadcast = ADLBroadcast(ts=now, insurance_fund=insurance_fund, tickers=[payload])
        msg = broadcast.model_dump_json()

        await r.publish("adl:broadcast", msg)
        await self._update_snapshot(payload)

    # ── Snapshot ─────────────────────────────────────────────────────

    async def _update_snapshot(self, ticker: ADLTickerPayload) -> None:
        r = self._redis
        assert r is not None

        snap_raw = await r.get("adl:snapshot")
        tickers: dict[str, dict] = {}
        insurance_fund: dict | None = None
        if snap_raw:
            try:
                existing = json.loads(snap_raw)
                for t in existing.get("tickers", []):
                    tickers[t["symbol"]] = t
                insurance_fund = existing.get("insurance_fund")
            except (json.JSONDecodeError, KeyError):
                pass

        ins_raw = await r.get("adl:insurance:latest")
        if ins_raw:
            try:
                insurance_fund = json.loads(ins_raw)
            except json.JSONDecodeError:
                pass

        tickers[ticker.symbol] = ticker.model_dump()
        snapshot = {
            "insurance_fund": insurance_fund,
            "tickers": list(tickers.values()),
            "updated_at": ticker.timestamp,
        }
        await r.setex("adl:snapshot", SNAPSHOT_TTL, json.dumps(snapshot))

    # ── Binance cross-reference ──────────────────────────────────────

    async def _check_fake_gap(
        self, symbol: str
    ) -> tuple[bool, float | None, float | None]:
        r = self._redis
        assert r is not None

        oi_change: float | None = None
        vol_change: float | None = None

        try:
            resp = await self._http.get(BINANCE_OI_URL, params={"symbol": symbol})
            if resp.status_code == 200:
                oi_data = resp.json()
                new_oi = float(oi_data.get("openInterest", 0))
                oi_key = f"adl:binance_oi:{symbol}"
                prev_raw = await r.get(oi_key)
                await r.setex(oi_key, 300, str(new_oi))
                if prev_raw and new_oi > 0:
                    prev_oi = float(prev_raw)
                    if prev_oi > 0:
                        oi_change = abs(new_oi - prev_oi) / prev_oi * 100

            resp = await self._http.get(BINANCE_TICKER_URL, params={"symbol": symbol})
            if resp.status_code == 200:
                vol_data = resp.json()
                new_vol = float(vol_data.get("quoteVolume", 0))
                vol_key = f"adl:binance_vol:{symbol}"
                prev_raw = await r.get(vol_key)
                await r.setex(vol_key, 300, str(new_vol))
                if prev_raw and new_vol > 0:
                    prev_vol = float(prev_raw)
                    if prev_vol > 0:
                        vol_change = abs(new_vol - prev_vol) / prev_vol * 100

        except httpx.HTTPError as exc:
            logger.warning("Binance API error for %s: %s", symbol, exc)
            return False, None, None

        is_fake = oi_change is not None and oi_change < settings.adl_binance_oi_threshold
        return is_fake, oi_change, vol_change


def _float(val: Any) -> float:
    if val is None:
        return 0.0
    try:
        return float(val)
    except (ValueError, TypeError):
        return 0.0
