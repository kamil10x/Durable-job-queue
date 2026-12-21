"""Run `alembic upgrade head` against DATABASE_URL: `python -m jobqueue.migrate`.

Run from the project root (the Docker WORKDIR), where alembic.ini and migrations/ live.
"""

from __future__ import annotations

from alembic import command
from alembic.config import Config

from .config import get_settings


def main() -> None:
    cfg = Config("alembic.ini")
    cfg.set_main_option("script_location", "migrations")
    cfg.set_main_option("sqlalchemy.url", get_settings().database_url.replace("%", "%%"))
    command.upgrade(cfg, "head")


if __name__ == "__main__":
    main()
