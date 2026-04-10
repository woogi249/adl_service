from contextlib import asynccontextmanager
from pathlib import Path
import asyncio
import logging

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse

from config import get_settings
from routers import adl

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")

settings = get_settings()


@asynccontextmanager
async def lifespan(app: FastAPI):
    from services.pipeline import ADLPipeline

    pipeline = ADLPipeline()
    task = asyncio.create_task(pipeline.run())

    # Start shared WebSocket broadcaster
    await adl.start_broadcaster()

    yield

    pipeline.stop()
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass


app = FastAPI(
    title="ADL Monitor Service",
    description="Bybit ADL Drawdown & Fake Gap Detection",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=[o.strip() for o in settings.cors_origins.split(",") if o.strip()],
    allow_credentials=False,
    allow_methods=["GET", "OPTIONS"],
    allow_headers=["Content-Type"],
)

app.include_router(adl.router)


_STATIC_DIR = Path(__file__).parent / "static"


@app.get("/adl")
async def adl_page():
    html = (_STATIC_DIR / "adl.html").read_text(encoding="utf-8")
    html = html.replace("__WS_TOKEN__", settings.adl_ws_token or "")
    return HTMLResponse(html)


@app.get("/health")
async def health():
    return {"status": "ok", "service": "adl-service"}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=8002)
