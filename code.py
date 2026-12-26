from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    app_env: str = "dev"
    jwt_secret: str = "dev-secret-change-me"
    webhook_secret: str = "whsec_aiopen_r2_test"
    enable_eval_hooks: bool = False
    database_url: str = "sqlite+aiosqlite:///./tomato_live.db"
    redis_url: str = "redis://localhost:6379/0"
    offer_ttl_seconds: int = 30
    rider_offline_seconds: int = 60
    dispatch_radius_km: float = 5.0

    class Config:
        env_file = ".env"


settings = Settings()
