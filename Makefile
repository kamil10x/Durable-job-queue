.PHONY: install db lint type test migrate
install:
	pip install -e ".[dev]"
db:
	docker compose up -d --wait db
lint:
	ruff check . && ruff format --check .
type:
	mypy
test:
	pytest
migrate:
	alembic upgrade head
