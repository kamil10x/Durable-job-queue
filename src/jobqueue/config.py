from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str = "postgresql+psycopg://jobqueue:jobqueue@localhost:5432/jobqueue"

    # Worker tuning. Heartbeat runs at lease/3, so a missed beat does not lose a job.
    worker_lease_seconds: float = 30.0
    worker_poll_interval: float = 1.0
    worker_reap_interval: float = 10.0
    # A job that runs longer than this stops being heartbeated and is taken back.
    worker_max_runtime_seconds: float = 60.0

    # Partner API. The timeout must stay below worker_max_runtime_seconds.
    partner_url: str = "http://localhost:9000"
    partner_timeout_seconds: float = 5.0


def get_settings() -> Settings:
    return Settings()
