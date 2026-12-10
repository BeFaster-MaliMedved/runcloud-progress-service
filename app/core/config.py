"""Service configuration, loaded from environment variables (and an optional .env file)."""

from __future__ import annotations

from functools import lru_cache
from typing import Literal
from urllib.parse import urlparse
from uuid import UUID

from pydantic import Field, SecretStr, ValidationError, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

SERVICE_NAME = "progress-service"
SERVICE_TITLE = "Progress Service"
SERVICE_VERSION = "0.1.0"

DATABASE_URL_SCHEME = "postgresql+psycopg://"


class ConfigurationError(RuntimeError):
    """Raised at startup when required configuration is missing or invalid."""


class Settings(BaseSettings):
    """All runtime settings. Field names map to upper-case environment variables."""

    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    app_env: Literal["local", "test", "dev", "prod"] = "local"
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"
    database_url: str = Field(
        description="SQLAlchemy URL of this service's own database (postgresql+psycopg://...).",
    )
    db_connect_timeout_seconds: int = Field(default=3, ge=1, le=30)

    # Microsoft Entra External ID access-token validation.
    auth_tenant_id: str = Field(description="Directory (tenant) ID of the External ID tenant.")
    auth_oidc_metadata_url: str = Field(description="Tenant OpenID Connect metadata URL.")
    auth_audience: str = Field(
        description="Accepted token audience(s), comma-separated: the API application (client) ID."
    )
    auth_required_scopes: str = Field(
        default="RunCloud.Access", description="Space-separated delegated scopes required."
    )
    auth_jwks_cache_seconds: int = Field(default=3600, ge=60, le=86400)
    auth_http_timeout_seconds: float = Field(default=5, gt=0, le=30)

    # Kafka consumers (the progress-worker process; offsets committed after the DB commit).
    kafka_bootstrap_servers: str = "localhost:9094"
    kafka_consumer_group: str = "progress-service"
    kafka_activities_topic: str = "runcloud.activities"
    kafka_training_plans_topic: str = "runcloud.training-plans"
    kafka_workouts_topic: str = "runcloud.workouts"
    consumer_max_attempts: int = Field(default=5, ge=1, le=20)
    consumer_batch_size: int = Field(default=100, ge=1, le=1000)
    worker_poll_seconds: float = Field(default=1.0, gt=0, le=60)
    lag_refresh_seconds: float = Field(default=15, ge=1, le=600)
    # A parked out-of-order plan event older than this is reported as a gap (rebuild the user).
    parked_event_alert_seconds: int = Field(default=600, ge=10, le=86400)
    # The worker counts as stalled when its heartbeat is older than this.
    worker_stale_seconds: int = Field(default=120, ge=10, le=3600)

    # gRPC client of the Activity Service (backfill, reconciliation, verification).
    activity_grpc_target: str = "activity-service:50051"
    grpc_service_name: str = "progress-service"
    grpc_service_token: SecretStr | None = Field(
        default=None, min_length=32, description="This service's gRPC secret. Never commit it."
    )
    grpc_deadline_seconds: float = Field(default=5, gt=0, le=60)
    grpc_max_retries: int = Field(default=2, ge=0, le=5)
    grpc_page_size: int = Field(default=200, ge=1, le=500)

    # Training Plan Service internal snapshots (rebuild of plan/workout projections).
    training_service_url: str = "http://training-service:8000"
    internal_progress_token: SecretStr | None = Field(
        default=None, min_length=32, description="Shared with the Training Plan Service."
    )
    service_http_timeout_seconds: float = Field(default=10, gt=0, le=60)

    # Rebuild.
    rebuild_history_years: int = Field(default=10, ge=1, le=30)
    rebuild_user_batch_size: int = Field(default=200, ge=1, le=1000)

    # GraphQL limits.
    graphql_max_depth: int = Field(default=6, ge=2, le=20)
    graphql_max_aliases: int = Field(default=15, ge=1, le=100)
    graphql_max_tokens: int = Field(default=2000, ge=100, le=20000)
    # Introspection and the GraphiQL IDE are for development; off in prod unless enabled.
    graphql_introspection: bool | None = None
    graphql_max_range_days: int = Field(default=731, ge=7, le=3660)

    @field_validator("database_url")
    @classmethod
    def _check_database_url(cls, value: str) -> str:
        if not value.startswith(DATABASE_URL_SCHEME):
            raise ValueError(
                f"must start with '{DATABASE_URL_SCHEME}', e.g. "
                f"{DATABASE_URL_SCHEME}progress_app:<password>@localhost:5432/progress_db"
            )
        return value

    @field_validator("auth_tenant_id")
    @classmethod
    def _check_tenant_id(cls, value: str) -> str:
        try:
            return str(UUID(value))
        except ValueError:
            raise ValueError("must be the tenant's directory ID (a GUID)") from None

    @field_validator("auth_audience", "auth_required_scopes")
    @classmethod
    def _check_not_blank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("must not be empty")
        return value

    @model_validator(mode="after")
    def _check_metadata_url(self) -> Settings:
        scheme = urlparse(self.auth_oidc_metadata_url).scheme
        if scheme != "https" and not (scheme == "http" and self.app_env == "test"):
            raise ValueError(
                "AUTH_OIDC_METADATA_URL must use https (http is accepted only when APP_ENV=test)"
            )
        return self

    @property
    def introspection_enabled(self) -> bool:
        if self.graphql_introspection is not None:
            return self.graphql_introspection
        return self.app_env != "prod"

    @property
    def auth_audiences(self) -> tuple[str, ...]:
        return tuple(part.strip() for part in self.auth_audience.split(",") if part.strip())

    @property
    def auth_required_scope_set(self) -> frozenset[str]:
        return frozenset(self.auth_required_scopes.split())


def load_settings(**overrides: object) -> Settings:
    """Build settings, turning validation errors into one actionable message."""
    try:
        return Settings(**overrides)  # type: ignore[arg-type]
    except ValidationError as exc:
        problems = []
        for error in exc.errors():
            variable = "_".join(str(part) for part in error["loc"]).upper() or "SETTINGS"
            problems.append(f"  - {variable}: {error['msg']}")
        raise ConfigurationError(
            f"{SERVICE_NAME}: invalid configuration\n"
            + "\n".join(problems)
            + "\nSet these environment variables or add them to a .env file (see .env.example)."
        ) from None


@lru_cache
def get_settings() -> Settings:
    return load_settings()
