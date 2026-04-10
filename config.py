from pydantic_settings import BaseSettings
from functools import lru_cache


class Settings(BaseSettings):
    # Redis
    redis_url: str = "redis://localhost:6379/0"

    # CORS
    cors_origins: str = "http://localhost:3000"

    # ADL Pipeline
    adl_drawdown_threshold: float = 30.0
    adl_gap_threshold: float = 1.0
    adl_new_listing_days: int = 30
    adl_binance_oi_threshold: float = 0.5
    adl_insurance_poll_interval: int = 60

    # Auth
    adl_ws_token: str = ""  # token required for WebSocket connections
    adl_max_ws_connections: int = 100

    # Rate Limiting
    rate_limit_rpm: int = 120

    class Config:
        env_file = ".env"
        env_file_encoding = "utf-8"
        extra = "ignore"


@lru_cache()
def get_settings() -> Settings:
    return Settings()
