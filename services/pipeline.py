"""Bybit ADL Drawdown / Fake-Gap Detection Pipeline.

Connects to Bybit linear-perp WebSocket, tracks 8-hour rolling highs in Redis,
computes drawdown warnings, and cross-references Binance for fake-gap detection.

Security fixes applied:
- Symbol validation (alphanumeric only)
- Price stored in sorted set member (no key explosion)
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
import time
from typing import Any

import httpx
import redis.asyncio as aioredis
import websockets

from config import get_settings
from models.schemas import ADLBroadcast, ADLTickerPayload, SymbolMeta

logger = logging.getLogger("adl_pipeline")
settings = get_settings()

_pipeline_instance: ADLPipeline | None = None

BYBIT_WS_URL = "wss://stream.bybit.com/v5/public/linear"
BYBIT_REST_INSTRUMENTS = "https://api.bybit.com/v5/market/instruments-info"
BINANCE_OI_URL = "https://fapi.binance.com/fapi/v1/openInterest"
BINANCE_TICKER_URL = "https://fapi.binance.com/fapi/v1/ticker/24hr"

EIGHT_HOURS = 8 * 3600
NEW_LISTING_SECONDS = settings.adl_new_listing_days * 86400
SUBSCRIBE_BATCH = 10
SNAPSHOT_TTL = 60
HIGH8H_TTL = EIGHT_HOURS + 60

# Symbol must be alphanumeric (e.g. BTCUSDT)
_SYMBOL_RE = re.compile(r"^[A-Z0-9]+$")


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

    async def run(self) -> None:
        global _pipeline_instance
        _pipeline_instance = self
        self._running = True
        self._redis = aioredis.from_url(settings.redis_url, decode_responses=True)
        logger.info("ADL pipeline starting")

        await self._registry.refresh()
        await asyncio.gather(self._refresh_loop(), self._ws_loop())

    def stop(self) -> None:
        self._running = False

    async def _refresh_loop(self) -> None:
        while self._running:
            await asyncio.sleep(300)
            try:
                await self._registry.refresh()
            except Exception:
                logger.exception("Symbol registry refresh failed")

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

    async def _handle_tick(self, data: dict[str, Any]) -> None:
        symbol = data.get("symbol", "")
        if not symbol or "-" in symbol or not _SYMBOL_RE.match(symbol):
            return

        last_price = _float(data.get("lastPrice"))
        mark_price = _float(data.get("markPrice"))
        index_price = _float(data.get("indexPrice"))
        funding_rate = _float(data.get("fundingRate")) * 100
        open_interest = _float(data.get("openInterest"))
        volume_24h = _float(data.get("turnover24h"))

        if last_price <= 0:
            return

        now = time.time()
        r = self._redis
        assert r is not None

        # ── 8h rolling high (price encoded in sorted set member) ─────
        zkey = f"adl:high8h:{symbol}"
        member = f"{last_price}:{now}"
        await r.zadd(zkey, {member: now})
        cutoff = now - EIGHT_HOURS
        await r.zremrangebyscore(zkey, "-inf", cutoff)
        await r.expire(zkey, HIGH8H_TTL)

        high_8h = await self._get_8h_high(symbol, last_price)

        drawdown_pct = (high_8h - last_price) / high_8h * 100 if high_8h > 0 else 0.0
        mark_last_gap_pct = abs(mark_price - last_price) / last_price * 100 if last_price > 0 else 0.0
        adl_warning = drawdown_pct >= settings.adl_drawdown_threshold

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

        # ── candidate score ──────────────────────────────────────────
        score = 0
        if 5 <= drawdown_pct < 10:
            score += 1
        elif 10 <= drawdown_pct < 15:
            score += 2
        if is_new_listing:
            score += 1
        abs_funding = abs(funding_rate)
        if abs_funding >= 0.05:
            score += 2
        elif abs_funding >= 0.03:
            score += 1
        if 0.3 <= mark_last_gap_pct < 1.0:
            score += 1

        is_candidate = score >= 1

        if not (adl_warning or is_fake_gap or is_candidate or drawdown_pct > 10):
            return

        payload = ADLTickerPayload(
            symbol=symbol,
            last_price=last_price,
            mark_price=mark_price,
            index_price=index_price,
            high_8h=high_8h,
            drawdown_pct=round(drawdown_pct, 2),
            mark_last_gap_pct=round(mark_last_gap_pct, 2),
            funding_rate=round(funding_rate, 4),
            open_interest=round(open_interest, 2),
            volume_24h=round(volume_24h, 2),
            is_new_listing=is_new_listing,
            adl_warning=adl_warning,
            is_fake_gap=is_fake_gap,
            is_candidate=is_candidate,
            candidate_score=score,
            binance_oi_change_pct=round(binance_oi_change, 2) if binance_oi_change is not None else None,
            binance_volume_change_pct=round(binance_vol_change, 2) if binance_vol_change is not None else None,
            timestamp=now,
        )

        broadcast = ADLBroadcast(ts=now, tickers=[payload])
        msg = broadcast.model_dump_json()

        await r.publish("adl:broadcast", msg)
        await self._update_snapshot(payload)

    async def _get_8h_high(self, symbol: str, current: float) -> float:
        r = self._redis
        assert r is not None

        zkey = f"adl:high8h:{symbol}"
        members = await r.zrange(zkey, 0, -1)
        if not members:
            return current

        high = current
        for member in members:
            try:
                price_str = member.split(":")[0]
                p = float(price_str)
                if p > high:
                    high = p
            except (ValueError, IndexError):
                continue
        return high

    async def _update_snapshot(self, ticker: ADLTickerPayload) -> None:
        r = self._redis
        assert r is not None

        snap_raw = await r.get("adl:snapshot")
        tickers: dict[str, dict] = {}
        if snap_raw:
            try:
                existing = json.loads(snap_raw)
                for t in existing.get("tickers", []):
                    tickers[t["symbol"]] = t
            except (json.JSONDecodeError, KeyError):
                pass

        tickers[ticker.symbol] = ticker.model_dump()
        snapshot = {
            "tickers": list(tickers.values()),
            "updated_at": ticker.timestamp,
        }
        await r.setex("adl:snapshot", SNAPSHOT_TTL, json.dumps(snapshot))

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
