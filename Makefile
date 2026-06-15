.PHONY: setup run test lint simulate consume

setup:
	python3 -m venv venv
	./venv/bin/pip install -r requirements.txt
	./venv/bin/pip install httpx

run:
	./venv/bin/python main.py

test:
	./venv/bin/pytest -v

lint:
	./venv/bin/pip install flake8
	./venv/bin/flake8 app/ main.py

simulate:
	./venv/bin/python scripts/simulate_load.py

consume:
	./venv/bin/python scripts/consume_stream.py
