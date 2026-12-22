# Project summary

A simulation of a market data pipeline: a generator that produces XAUUSD-shaped packets, an asyncio queue with a circuit breaker, and a keyword sentiment worker. Nothing here connects to a market, an exchange or a model.

This document counts what is in the repository and describes what each module does. It does not report test results, coverage, throughput, latency or accuracy: this repository has no harness that measures them, and the numbers that used to be on this page were not measured by anything.

## Modules

| file | lines | what it does |
|---|---|---|
| `core_pipeline/ingestion.py` | 173 | `DataIngestionEngine` with `generate_market_data()` (async generator), `stream_data_batch()` and `get_stats()`. Packets are generated locally from random numbers; `source` is a label on the packet, not a connection |
| `core_pipeline/queue_manager.py` | 419 | `PipelineQueue` (bounded asyncio queue, overflow policy, `health_check()`) and `QueueManager` (circuit breaker around enqueue/dequeue, reset, metrics) |
| `core_pipeline/agent_analyzer.py` | 295 | `SentimentScorer` with `score_sentiment()` and `calculate_alpha_bias()`, and `SentimentAnalysisAgent` with `analyze_packet()`, `process_queue_items()` and `continuous_analysis_loop()`. Scoring is a keyword list plus a threshold |
| `stats.py` | 55 | prints file and line counts |
| `DELIVERY.py` | 42 | prints the same counts in a longer form |

## Tests

| file | lines | test functions |
|---|---|---|
| `tests/test_analyzer.py` | 593 | 38 |
| `tests/test_ingestion.py` | 323 | 20 |

58 test functions in total. Run them with `python3 -m pytest tests`. The suite needs Python 3.11 or newer (the modules import `datetime.UTC`) and `pytest-asyncio`.

## Structure

```
core_pipeline/
  ingestion.py        DataIngestionEngine -> generate_market_data, stream_data_batch, get_stats
  queue_manager.py    PipelineQueue -> enqueue, dequeue, health_check
                      QueueManager  -> enqueue_with_circuit_breaker, dequeue_with_circuit_breaker, reset_circuit_breaker
  agent_analyzer.py   SentimentScorer -> score_sentiment, calculate_alpha_bias
                      SentimentAnalysisAgent -> analyze_packet, process_queue_items, continuous_analysis_loop
tests/
  test_ingestion.py   MarketDataPacket, DataIngestionEngine, integration, error handling
  test_analyzer.py    queue metrics, PipelineQueue, QueueManager, SentimentScorer, agent, integration
DELIVERY.py           file report
stats.py              file report
```

## What is not measured here

| quantity | state |
|---|---|
| test results | run the suite; this document does not assert an outcome |
| coverage | no coverage configuration in the repo |
| end-to-end latency | no harness; no number is claimed |
| ingestion throughput | no harness; no number is claimed |
| sentiment accuracy | no labelled dataset in the repo, so accuracy cannot be computed from it |

## Requirements

Python 3.11 or newer, `pytest` and `pytest-asyncio` for the tests. `requirements.txt` lists the rest.
