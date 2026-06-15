# bets-to-bet-stream

A high-performance technical showcase demonstrating a clean-room implementation of a real-time betting event streaming engine.

## Overview
This service ingests raw betting events, applies complex business transformations, and exposes a high-throughput stream for downstream consumption.

## Key Technical Patterns
- **Asynchronous Processing:** Built with Python's `asyncio` for non-blocking I/O.
- **Type Safety:** Strict data validation using `Pydantic`.
- **Clean Architecture:** Separation of concerns between ingestion (Input), logic (Domain), and streaming (Output).
- **Extensibility:** Interface-based design to support multiple stream providers (e.g., Kafka, WebSockets).
- **Automation & DX:** includes a `Makefile` for local development and GitHub Actions for CI.

## Developer Experience (DX)
We provide a `Makefile` to simplify common tasks:
- `make setup`: Create venv and install dependencies.
- `make test`: Run the test suite.
- `make run`: Start the API server.
- `make simulate`: Run a load generator that sends mock bets.
- `make consume`: Run a client that subscribes to the event stream.

## Continuous Integration
Automated testing is configured via GitHub Actions (`.github/workflows/ci.yml`), running on every push to the `master` or `main` branches.

## Quick Start
```bash
python -m venv venv
source venv/bin/activate
pip install -r requirements.txt
python main.py
```
