# XAUUSD data pipeline and sentiment worker (simulation)

An asyncio queue and a keyword-based sentiment worker, fed by a local market data simulator.

**Status: sketch.** The modules do not import on Python 3.10, and the test suite is not green. Details below, because they are the useful part.

## What it does

| file | lines | what it is |
|---|---|---|
| `core_pipeline/ingestion.py` | 173 | generates `MarketDataPacket` objects locally at a configurable rate. There is no Bloomberg, Reuters or Twitter connection; `source` is a label on a random packet |
| `core_pipeline/queue_manager.py` | 419 | `asyncio.Queue` with a size limit, an overflow policy, a circuit breaker and health counters |
| `core_pipeline/agent_analyzer.py` | 295 | matches sentiment keywords in the packet text and emits BULLISH / BEARISH / NEUTRAL with a confidence score |
| `stats.py` | 55 | prints file and line counts |
| `DELIVERY.py` | 153 | prints a project summary |

## Test state (22 Dec 2026)

The code imports `from datetime import UTC`, which is Python 3.11 and newer. On Python 3.10 nothing imports, including the tests.

With that import patched and `pytest-asyncio` installed, on Python 3.10:

- `tests/test_analyzer.py`: 36 passed, 2 failed in 56 s. The two failures are the end-to-end pipeline tests.
- `tests/test_ingestion.py`: did not finish within 110 s.

`DELIVERY.py` prints "Coverage: 100% (58/58 tests PASSING)". That was not the state of the suite when I ran it, and the line counts it prints do not match the files in the repo (it lists `agent_analyzer.py` at 471 lines; the file is 295).

## What is not here

- No live data source, no exchange, no broker.
- No model. The "AI sentiment engine" is a keyword list and a score.
- No measured throughput or latency. The "10,000+ packets/sec" and "under 0.5 ms dequeue" figures in the earlier README were targets written as results.

## Running it

Needs Python 3.11 or newer as written.

```bash
python3 -m pytest tests
python3 stats.py
```
