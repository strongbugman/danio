all: test

# Database Test Environment Variables
export MYSQL_PASSWORD ?= letmein
export MYSQL_HOST ?= 192.168.2.4
export MYSQL_PORT ?= 3306
export POSTGRES_PASSWORD ?= letmein
export POSTGRES_HOST ?= 192.168.2.4
export POSTGRES_PORT ?= 5432

version = $(shell python3 -c 'import re; print(re.search(r"version\s*=\s*\"([^\"]+)\"", open("pyproject.toml").read()).group(1))')

.PHONY: install lint format test docs tag pypi_release github_release release clean

install:
	uv sync --all-extras

lint:
	uv run ruff check danio tests
	uv run ruff format --check danio tests
	uv run mypy --ignore-missing-imports danio

format:
	-uv run ruff check --fix danio tests
	uv run ruff format danio tests

test: install
	uv run ruff check danio tests
	uv run ruff format --check danio tests
	uv run mypy --ignore-missing-imports danio
	uv run pytest --cov danio --cov-report term-missing tests/

test-all: install
	uv run --with nox --with nox-uv nox

docs: install
	uv run mkdocs build --strict

clean:
	rm -rf .eggs *.egg-info dist build site .pytest_cache .coverage .ruff_cache .venv
