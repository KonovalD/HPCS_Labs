import socket

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy.engine import URL

from app.schemas.task import ClaimMode, StoreMode


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", case_sensitive=True, extra="ignore")

    POSTGRES_HOST: str = "db"
    POSTGRES_PORT: int = 5432
    POSTGRES_DB: str
    POSTGRES_USER: str
    POSTGRES_PASSWORD: str

    DB_POOL_SIZE: int = Field(default=5, ge=1)
    POD_NAME: str = Field(default_factory=socket.gethostname)

    @property
    def database_url(self) -> URL:
        return URL.create(
            drivername="postgresql+asyncpg",
            username=self.POSTGRES_USER,
            password=self.POSTGRES_PASSWORD,
            host=self.POSTGRES_HOST,
            port=self.POSTGRES_PORT,
            database=self.POSTGRES_DB,
        )


class WorkerSettings(BaseSettings):
    """Lab 4 worker settings; a separate class so the web service needs none of these variables."""

    model_config = SettingsConfigDict(env_file=".env", case_sensitive=True, extra="ignore")

    WEB_URL: str = "http://web:8000"
    LEASE_SECONDS: float = Field(default=5, gt=0)
    POLL_INTERVAL_MS: float = Field(default=100, ge=0)
    FAIL_RATE: float = Field(default=0, ge=0, le=1)
    WORKER_ID: str = Field(default_factory=socket.gethostname)
    METRICS_PORT: int = 9100
    # Lab 4 step 10: the processing step runs k passes over the slice and checks for cancellation after each one.
    PROCESS_PASSES: int = Field(default=1, ge=1)
    # Lab 4 steps 3-4 switch these per experiment; the defaults are the correct (final) behaviour.
    CLAIM_MODE: ClaimMode = "skip_locked"
    STORE_MODE: StoreMode = "idempotent"


settings = Settings()
