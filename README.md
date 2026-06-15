# event-stream-engine

A high-performance, clean-room implementation of a generic real-time event transformation and streaming engine.

## Overview
This project serves as a technical showcase for building scalable, decoupled, and reactive systems using modern Python. It moves beyond specific domain logic (like betting) to demonstrate foundational architectural patterns.

## Architectural Highlights
- **Clean Room Implementation:** Zero proprietary logic; focus on generic event-driven design.
- **SOLID Principles:** Extensive use of Interfaces (`app/core/interfaces.py`) to decouple logic from the transport layer.
- **Asyncio Pipeline:** High-throughput ingestion using `FastAPI` BackgroundTasks and `asyncio.Queue`.
- **Observer Pattern:** Reactive streaming via Server-Sent Events (SSE).

## Core Components
- **Models (`app/models/events.py`):** Schema definitions using `Pydantic` for strict type safety.
- **Interfaces (`app/core/interfaces.py`):** Abstract base classes defining the system's contract.
- **Engine (`app/services/engine.py`):** Concrete implementations of the transformation and streaming logic.

## Getting Started
### Local Setup
```bash
make setup
```

### Run API & Stream
1. **Terminal 1:** `make run`
2. **Terminal 2:** `make consume`
3. **Terminal 3:** `make simulate`

## CI/CD
Automated testing and linting are handled via GitHub Actions on every push.
