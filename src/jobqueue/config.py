from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str = "postgresql+psycopg://jobqueue:jobqueue@localhost:5432/jobqueue"


def get_settings() -> Settings:
    return Settings()
