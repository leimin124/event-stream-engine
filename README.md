# event-stream-engine

A high-performance, clean-room implementation of a generic real-time event transformation and streaming engine.

## Overview
This project serves as a technical showcase for building scalable, decoupled, and reactive systems using modern Python. It moves beyond specific domain logic (like betting) to demonstrate foundational architectural patterns.

## Architectural Highlights
- **Clean Room Implementation:** Zero proprietary logic; focus on generic event-driven design.
- **SOLID Principles:** Extensive use of Interfaces (`app/core/interfaces.py`) to decouple logic from the transport layer.
- **Asyncio Pipeline:** High-throughput ingestion using `FastAPI` BackgroundTasks and `asyncio.Queue`.
- **Observer Pattern:** Reactive streaming via Server-Sent Events (SSE).
- **Cloud Native:** Ready for Kubernetes with Helm Charts (`charts/`).
- **Observability:** Built-in Prometheus metrics (`/metrics`).
- **Quality Assurance:** Strict linting with `Ruff` and type checking with `Mypy`.

## Core Components
- **Models (`app/models/events.py`):** Schema definitions using `Pydantic` for strict type safety.
- **Interfaces (`app/core/interfaces.py`):** Abstract base classes defining the system's contract.
- **Engine (`app/services/engine.py`):** Concrete implementations of the transformation and streaming logic.
- **Infrastructure (`charts/`):** Helm charts for Kubernetes deployment.

## Getting Started
### Local Setup
```bash
make setup
```

## Developer Experience (DX)
We provide a `Makefile` to simplify common tasks:
- `make setup`: Create venv and install dependencies.
- `make check`: Run linter (`ruff`), type checker (`mypy`), and tests.
- `make run`: Start the API server.
- `make simulate`: Run a load generator that sends mock events.
- `make consume`: Run a client that subscribes to the event stream.
- `make helm-lint`: Validate the Kubernetes Helm charts.

## Observability
Once the server is running, you can access metrics at:
- `GET /metrics`: Prometheus-compatible metrics for monitoring throughput and latency.
- `GET /health`: Health check endpoint for Kubernetes liveness/readiness probes.

### Run API & Stream
1. **Terminal 1:** `make run`
2. **Terminal 2:** `make consume`
3. **Terminal 3:** `make simulate`

## CI/CD
Automated testing and linting are handled via GitHub Actions on every push.
