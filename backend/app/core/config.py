from pydantic import model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=(".env", "../.env"),
        env_file_encoding="utf-8",
        extra="ignore",
    )

    postgres_user: str = "streamguard"
    postgres_password: str = "streamguard_dev"
    postgres_db: str = "streamguard"
    postgres_host: str = "localhost"
    postgres_port: int = 41432
    database_url: str | None = None
    kafka_bootstrap_servers: str = "127.0.0.1:41922"
    kafka_topic_events: str = "ecommerce.events"
    elasticsearch_url: str = "http://localhost:41601"
    elasticsearch_index_events: str = "streamguard-events"
    backend_host: str = "0.0.0.0"
    backend_port: int = 41827
    cors_origins: str = "http://localhost:41731,http://127.0.0.1:41731"
    log_level: str = "INFO"

    @model_validator(mode="after")
    def build_database_url(self) -> "Settings":
        if not self.database_url:
            self.database_url = (
                f"postgresql+asyncpg://{self.postgres_user}:{self.postgres_password}"
                f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
            )
        return self

    @property
    def cors_origin_list(self) -> list[str]:
        return [o.strip() for o in self.cors_origins.split(",") if o.strip()]


settings = Settings()
