# Bronze Layer Architecture — Coinbase Pipeline

## Overview

The Bronze layer is the raw ingestion stage of the Coinbase medallion pipeline.
It connects to the Coinbase Advanced Trade WebSocket, parses incoming market
event messages, and writes them to a Delta Lake table with full audit lineage.

## Component diagram

```
Coinbase WS Feed
      │
      ▼
BronzeIngestionLoop          ← orchestrates lifecycle
  ├── WebSocketApp           ← receives raw JSON strings (WS thread)
  ├── BronzeParser           ← parses raw JSON → structured dict (WS thread)
  ├── in-memory buffer       ← guarded by threading.Lock()
  │     └── back-pressure    ← drops events when buffer ≥ max_buffer_size
  └── flush loop             ← main thread, triggers on size or timeout
        │
        ▼
BronzeWriter
  ├── ensure_table_exists()  ← idempotent DDL with all properties
  ├── _split_quality()       ← separates valid rows from quarantine rows
  ├── _execute_merge()       ← Delta MERGE (exactly-once)
  ├── _write_quarantine()    ← failed rows → quarantine Delta table
  └── _write_checkpoint()    ← last batch_id → durable file
```

## Module responsibilities

| Module | Responsibility |
|---|---|
| `config/bronze_config.py` | All config; frozen dataclass; env-specific singletons |
| `bronze/bronze_schema.py` | Canonical schema; REQUIRED_COLUMNS quality contract |
| `bronze/bronze_parser.py` | Stateless raw→structured parser; zero Spark dependency |
| `bronze/bronze_writer.py` | Delta MERGE writer; quarantine; retry; metrics |
| `bronze/bronze_ingestion_loop.py` | WS lifecycle; buffer; flush scheduling; checkpoint |
| `bronze_ingestion.py` | Databricks notebook entry point |

## Schema evolution policy

Schema version is stored in `_schema_version` on every row.

- **Additive changes** (new nullable column): bump minor version, add field to
  `bronze_schema.py`, run `ALTER TABLE ... ADD COLUMN`.
- **Breaking changes** (rename, type change, drop): bump major version, create
  a new table version, migrate via `INSERT INTO new SELECT ... FROM old`.
- Silver reads `_schema_version` to decide which parsing branch to use.

## Partitioning strategy

Table is partitioned by `_partition_date` (string "YYYY-MM-DD") derived from
`event_time` (the WebSocket event timestamp), not from `_ingest_timestamp`.

**Why event time?** Late-arriving batches write to the correct date partition
regardless of when they were ingested. Date queries always hit the right partition.

**Why not hour/minute?** At BTC-USD volume (~3 trades/sec), minute partitioning
creates ~1440 partitions/day with tiny files. Date partitioning stays manageable.

## Exactly-once guarantee

Bronze uses Delta MERGE with `(product_id, trade_id, sequence)` as the
composite natural key. Re-running a batch inserts zero rows for already-committed
events. Safe at petabyte scale because MERGE reads only the matching partition(s).

## Back-pressure model

Hard buffer cap at `max_buffer_size` events. New events dropped (counted, logged)
when the buffer is full. The `dropped_count` is exposed in `BatchWriteMetrics`
for the monitoring layer.

## Recovery runbook

See the "Recovery runbook" section in `bronze_ingestion.py`.
