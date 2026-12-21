FROM python:3.11-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

# README.md* is optional: it is copied only if it exists (pyproject may reference it).
COPY pyproject.toml alembic.ini README.md* ./
COPY src ./src
COPY migrations ./migrations
RUN pip install .

# Each compose service sets its own command.