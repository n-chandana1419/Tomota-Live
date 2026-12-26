from functools import lru_cache
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    app_env: str = "dev"
    app_name: str = "Tomato Live Backend"
    jwt_secret: str = "dev-secret-change-me-in-production-32chars"
    jwt_algorithm: str = "HS256"
    jwt_expire_hours: int = 24

    webhook_secret: str = "whsec_aiopen_r2_test"
    webhook_max_age_seconds: int = 300
    webhook_future_skew_seconds: int = 60

    enable_eval_hooks: bool = True
    database_url: str = "sqlite+aiosqlite:///./tomato_live.db"
    redis_url: str = "redis://localhost:6379/0"
    redis_fallback_to_memory: bool = True

    offer_ttl_seconds: int = 30
    offer_wait_seconds: float = 30.0
    offer_poll_interval_seconds: float = 0.08
    dispatch_workers: int = 16
    dispatch_max_retries: int = 120
    dispatch_retry_delay_seconds: float = 0.25
    dispatch_radius_km: float = 8.0
    rider_offline_seconds: int = 60

    city_avg_speed_kmh: float = 22.0
    road_factor: float = 1.3
    default_prep_seconds: int = 600
    pickup_handover_seconds: int = 90
    dropoff_handover_seconds: int = 60

    # Bonus: Route batching (pair 2 compatible orders on 1 route to 1 rider)
    batching_enabled: bool = True
    batch_pickup_radius_km: float = 2.0
    batch_max_detour_km: float = 2.5
    batch_min_direction_similarity: float = 0.25

    # Bonus: Surge-aware assignment
    surge_max_multiplier: float = 2.5
    surge_batch_boost_threshold: float = 1.25

    # Bonus: Sliding-window rate limiting
    rate_limit_enabled: bool = True
    rate_limit_default_per_min: int = 1200
    rate_limit_auth_per_min: int = 60
    rate_limit_support_per_min: int = 60
    rate_limit_webhook_per_min: int = 1200

    cors_origins: str = "*"

    # Optional LLM providers for AI support (pure HTTP, no extra SDK required)
    gemini_api_key: str | None = None
    openai_api_key: str | None = None
    openai_base_url: str = "https://api.openai.com/v1"
    llm_model: str = "gemini-2.0-flash"

    def cors_origin_list(self) -> list[str]:
        if self.cors_origins.strip() == "*":
            return ["*"]
        return [o.strip() for o in self.cors_origins.split(",") if o.strip()]

    def is_sqlite(self) -> bool:
        return self.database_url.startswith("sqlite")


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()


settings = get_settings()
