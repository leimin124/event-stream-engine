# bets-to-bet-stream

A high-performance technical showcase demonstrating a clean-room implementation of a real-time betting event streaming engine.

## Overview
This service ingests raw betting events, applies complex business transformations, and exposes a high-throughput stream for downstream consumption.

## Key Technical Patterns
- **Asynchronous Processing:** Built with Python's `asyncio` for non-blocking I/O.
- **Type Safety:** Strict data validation using `Pydantic`.
- **Clean Architecture:** Separation of concerns between ingestion (Input), logic (Domain), and streaming (Output).
- **Extensibility:** Interface-based design to support multiple stream providers (e.g., Kafka, WebSockets).

## Quick Start
```bash
python -m venv venv
source venv/bin/activate
pip install -r requirements.txt
python main.py
```
