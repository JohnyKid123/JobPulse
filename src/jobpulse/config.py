"""Typed application settings."""

from __future__ import annotations

from uuid import uuid4

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime configuration loaded from environment variables."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    database_url: str = "sqlite+aiosqlite:///./jobpulse.db"
    lease_seconds: int = Field(default=30, ge=1)
    poll_interval_seconds: float = Field(default=1.0, gt=0)
    max_concurrent_tasks: int = Field(default=8, ge=1)
    enable_background_loops: bool = True
    worker_id: str = Field(default_factory=lambda: f"worker-{uuid4().hex[:12]}")
    heartbeat_interval_seconds: float | None = None

    @field_validator("database_url")
    @classmethod
    def normalize_database_url(cls, value: str) -> str:
        if value.startswith("postgres://"):
            return "postgresql+asyncpg://" + value.removeprefix("postgres://")
        if value.startswith("postgresql://"):
            return "postgresql+asyncpg://" + value.removeprefix("postgresql://")
        if value.startswith("sqlite://") and not value.startswith("sqlite+aiosqlite://"):
            return "sqlite+aiosqlite://" + value.removeprefix("sqlite://")
        return value

    @property
    def heartbeat_seconds(self) -> float:
        if self.heartbeat_interval_seconds is not None:
            return self.heartbeat_interval_seconds
        return max(self.lease_seconds / 3.0, 0.1)

    @property
    def is_sqlite(self) -> bool:
        return self.database_url.startswith("sqlite")
