import json
from urllib.parse import urlsplit

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="ORDER_",
        env_file=".env",
        extra="ignore",
    )

    database_url: SecretStr = SecretStr(
        "sqlite+aiosqlite:///./order.db"
    )

    kafka_bootstrap_servers: str = "localhost:9092"
    created_topic: str = "order.created"
    kafka_enabled: bool = False

    tracker_base_url: str = "http://localhost:8004"

    coordinator_base_url: str = "http://localhost:8000"
    coordinator_request_timeout_seconds: float = Field(
        default=10.0,
        ge=0.1,
        le=30.0,
    )

    seller_urls: str = (
        '{"seller-1":"http://seller-1:8101",'
        '"seller-2":"http://seller-2:8102",'
        '"seller-3":"http://seller-3:8103",'
        '"seller-4":"http://seller-4:8104",'
        '"seller-5":"http://seller-5:8105"}'
    )

    seller_request_timeout_seconds: float = Field(
        default=3.0,
        ge=0.1,
        le=30.0,
    )

    auth_enabled: bool = False
    auth_public_url: str = "http://localhost:8080"
    auth_allow_insecure_http: bool = False
    auth_providers: str = "google"

    supabase_url: str = ""
    supabase_publishable_key: str = ""

    auth_session_seconds: int = Field(
        default=3600,
        ge=60,
        le=28800,
    )

    log_level: str = Field(default="INFO")

    @field_validator("log_level")
    @classmethod
    def valid_level(cls, value: str) -> str:
        value = value.upper()

        if value not in {
            "DEBUG",
            "INFO",
            "WARNING",
            "ERROR",
            "CRITICAL",
        }:
            raise ValueError("unsupported log level")

        return value

    @property
    def seller_url_map(self) -> dict[str, str]:
        try:
            values = json.loads(self.seller_urls)
        except json.JSONDecodeError as exc:
            raise ValueError(
                "ORDER_SELLER_URLS must be valid JSON"
            ) from exc

        expected = {
            "seller-1",
            "seller-2",
            "seller-3",
            "seller-4",
            "seller-5",
        }

        if not isinstance(values, dict) or set(values) != expected:
            raise ValueError(
                "ORDER_SELLER_URLS must contain seller-1 through seller-5"
            )

        return {
            str(key): str(value).rstrip("/")
            for key, value in values.items()
        }

    @property
    def providers(self) -> list[str]:
        return list(
            dict.fromkeys(
                provider.strip()
                for provider in self.auth_providers.split(",")
                if provider.strip()
            )
        )

    @model_validator(mode="after")
    def valid_auth(self):
        self.auth_public_url = self.auth_public_url.rstrip("/")
        self.supabase_url = self.supabase_url.rstrip("/")

        if self.auth_enabled:
            origin = urlsplit(self.auth_public_url)

            if (
                origin.scheme not in {"http", "https"}
                or not origin.hostname
                or origin.username
                or origin.password
                or origin.path
                or origin.query
                or origin.fragment
            ):
                raise ValueError(
                    "ORDER_AUTH_PUBLIC_URL must be an exact HTTP(S) origin"
                )

            if (
                origin.scheme == "http"
                and origin.hostname not in {
                    "localhost",
                    "127.0.0.1",
                    "::1",
                }
                and not self.auth_allow_insecure_http
            ):
                raise ValueError(
                    "Public HTTP auth requires explicit "
                    "ORDER_AUTH_ALLOW_INSECURE_HTTP=true for a demo"
                )

            auth = urlsplit(self.supabase_url)

            if (
                auth.scheme != "https"
                or not auth.hostname
                or auth.username
                or auth.password
                or auth.path
                or auth.query
                or auth.fragment
                or not self.supabase_publishable_key
            ):
                raise ValueError(
                    "Auth requires an HTTPS Supabase URL and "
                    "publishable key"
                )

            if not self.providers or not set(self.providers) <= {
                "google",
                "facebook",
                "linkedin_oidc",
            }:
                raise ValueError(
                    "Supported auth providers: "
                    "google,facebook,linkedin_oidc"
                )

        return self