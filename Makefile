.PHONY: setup run test lint format check simulate consume docker-build helm-lint

setup:
	python3 -m venv venv
	./venv/bin/pip install -r requirements.txt

run:
	./venv/bin/python main.py

test:
	./venv/bin/pytest -v

lint:
	./venv/bin/ruff check .
	./venv/bin/mypy .

format:
	./venv/bin/ruff format .

check: lint test

simulate:
	./venv/bin/python scripts/simulate_load.py

consume:
	./venv/bin/python scripts/consume_stream.py

docker-build:
	docker build -t leimin124/event-stream-engine:latest .

helm-lint:
	helm lint charts/event-stream-engine
