"""ADL monitoring endpoints with security hardening.

- Token auth on WebSocket
- Shared Redis pubsub fan-out (1 subscription for all clients)
- Connection limit
- Rate limiting on REST endpoints
"""

from __future__ import annotations

import asyncio
import json
import logging
import time

import redis.asyncio as aioredis
import redis.exceptions as redis_exc
from fastapi import APIRouter, WebSocket, WebSocketDisconnect, Request, HTTPException

from config import get_settings

logger = logging.getLogger("adl_router")
settings = get_settings()

router = APIRouter(prefix="/api/adl", tags=["adl"])

# ── Shared Redis pool ────────────────────────────────────────────────────────
_redis_pool: aioredis.Redis | None = None


async def _get_redis() -> aioredis.Redis:
    global _redis_pool
    if _redis_pool is None:
        _redis_pool = aioredis.from_url(settings.redis_url, decode_responses=True)
    return _redis_pool


# ── Rate limiter (in-memory, per-IP) ─────────────────────────────────────────
_rate_buckets: dict[str, list[float]] = {}


def _check_rate(ip: str) -> None:
    now = time.time()
    bucket = _rate_buckets.setdefault(ip, [])
    # prune entries older than 60s
    cutoff = now - 60
    _rate_buckets[ip] = [t for t in bucket if t > cutoff]
    if len(_rate_buckets[ip]) >= settings.rate_limit_rpm:
        raise HTTPException(status_code=429, detail="Rate limit exceeded")
    _rate_buckets[ip].append(now)


# ── WebSocket broadcaster (shared pubsub fan-out) ────────────────────────────
class _Broadcaster:
    def __init__(self) -> None:
        self._clients: set[WebSocket] = set()
        self._task: asyncio.Task | None = None
        self._started = False

    async def start(self) -> None:
        if self._started:
            return
        self._started = True
        self._task = asyncio.create_task(self._relay_loop())

    async def _relay_loop(self) -> None:
        while True:
            try:
                r = await _get_redis()
                pubsub = r.pubsub()
                await pubsub.subscribe("adl:broadcast")
                logger.info("Broadcaster subscribed to adl:broadcast")

                while True:
                    msg = await pubsub.get_message(
                        ignore_subscribe_messages=True, timeout=1.0
                    )
                    if msg and msg["type"] == "message":
                        await self._fan_out(msg["data"])

            except (redis_exc.ConnectionError, redis_exc.RedisError, OSError) as exc:
                logger.warning("Broadcaster Redis error: %s, reconnecting in 3s", exc)
                await asyncio.sleep(3)
            except Exception:
                logger.exception("Broadcaster unexpected error, restarting in 5s")
                await asyncio.sleep(5)

    async def _fan_out(self, data: str) -> None:
        dead: set[WebSocket] = set()
        for ws in self._clients:
            try:
                await ws.send_text(data)
            except Exception:
                dead.add(ws)
        self._clients -= dead

    def add(self, ws: WebSocket) -> bool:
        if len(self._clients) >= settings.adl_max_ws_connections:
            return False
        self._clients.add(ws)
        return True

    def remove(self, ws: WebSocket) -> None:
        self._clients.discard(ws)

    @property
    def count(self) -> int:
        return len(self._clients)


_broadcaster = _Broadcaster()


async def start_broadcaster() -> None:
    await _broadcaster.start()


# ── REST endpoints ───────────────────────────────────────────────────────────

@router.get("/snapshot")
async def adl_snapshot(request: Request):
    _check_rate(request.client.host if request.client else "unknown")
    try:
        r = await _get_redis()
        raw = await r.get("adl:snapshot")
        if raw:
            return json.loads(raw)
    except (ConnectionError, OSError, redis_exc.ConnectionError, redis_exc.RedisError):
        logger.warning("Redis unavailable for snapshot")
    return {"insurance_fund": None, "tickers": [], "updated_at": None}


@router.get("/insurance")
async def insurance_fund_status(request: Request):
    _check_rate(request.client.host if request.client else "unknown")
    try:
        r = await _get_redis()
        raw = await r.get("adl:insurance:latest")
        if raw:
            return json.loads(raw)
    except (ConnectionError, OSError, redis_exc.ConnectionError, redis_exc.RedisError):
        logger.warning("Redis unavailable for insurance fund status")
    return {"coin": "USDT", "total_balance": 0, "total_high_8h": 0, "total_drawdown_pct": 0, "adl_warning": False, "warning_pools": [], "timestamp": None}


@router.get("/pools")
async def adl_pools(request: Request):
    _check_rate(request.client.host if request.client else "unknown")
    try:
        r = await _get_redis()
        raw = await r.get("adl:pools:latest")
        if raw:
            return json.loads(raw)
    except (ConnectionError, OSError, redis_exc.ConnectionError, redis_exc.RedisError):
        logger.warning("Redis unavailable for pools")
    return []


@router.get("/symbols")
async def adl_symbols(request: Request):
    _check_rate(request.client.host if request.client else "unknown")
    try:
        from services.pipeline import _pipeline_instance

        if _pipeline_instance and _pipeline_instance._registry.symbols:
            symbols = list(_pipeline_instance._registry.symbols.values())
            return {
                "symbols": [s.model_dump() for s in symbols],
                "total": len(symbols),
            }
    except (ImportError, AttributeError):
        pass

    return {"symbols": [], "total": 0}


@router.get("/health")
async def adl_health():
    return {
        "status": "ok",
        "service": "adl-service",
        "ws_connections": _broadcaster.count,
    }


# ── WebSocket endpoint ───────────────────────────────────────────────────────

@router.websocket("/ws")
async def adl_ws(ws: WebSocket):
    # Auth: require token in query param
    token = ws.query_params.get("token", "")
    if settings.adl_ws_token and token != settings.adl_ws_token:
        await ws.close(code=4001, reason="Unauthorized")
        return

    # Connection limit
    await ws.accept()
    if not _broadcaster.add(ws):
        await ws.send_text(json.dumps({"error": "Too many connections"}))
        await ws.close(code=1013, reason="Too many connections")
        return

    try:
        # Send cached snapshot on connect
        try:
            r = await _get_redis()
            cached = await r.get("adl:snapshot")
            if cached:
                await ws.send_text(cached)
        except (redis_exc.ConnectionError, redis_exc.RedisError):
            pass

        # Keep connection alive, listen for client disconnect
        while True:
            try:
                await asyncio.wait_for(ws.receive_text(), timeout=60)
            except asyncio.TimeoutError:
                # Send ping to check if client is alive
                await ws.send_text('{"type":"ping"}')

    except WebSocketDisconnect:
        logger.debug("ADL WebSocket client disconnected")
    except Exception:
        logger.debug("ADL WebSocket closed")
    finally:
        _broadcaster.remove(ws)
