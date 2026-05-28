.PHONY: install dev test lint run docker-up docker-down demo mcp-inspect dashboard clean-runtime

install:
	python -m pip install -e .

dev:
	python -m pip install -e ".[dev]"

test:
	pytest -q

lint:
	ruff check src tests

run:
	./scripts/run_local.sh

docker-up:
	docker compose up --build

docker-down:
	docker compose down --remove-orphans

demo:
	python scripts/demo_client.py

mcp-inspect:
	python -m resilient_agents.mcp_tools.server

dashboard:
	python -m uvicorn resilient_agents.frontend.app:app --host 0.0.0.0 --port 8080

clean-runtime:
	rm -rf runtime/*.sqlite3 runtime/*.sqlite3-*
