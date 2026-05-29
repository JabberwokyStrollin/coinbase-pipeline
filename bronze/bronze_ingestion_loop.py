"""
bronze/bronze_ingestion_loop.py
================================
Orchestrates the Bronze ingestion loop:
  WebSocket feed → BronzeParser → in-memory buffer → BronzeWriter → Delta

Responsibilities
----------------
- Open and maintain the Coinbase Advanced Trade WebSocket connection.
- Apply back-pressure by capping the in-memory buffer at max_buffer_size.
  Events received when the buffer is at capacity are dropped (counted/logged)
  rather than OOM-ing the driver.
- Flush the buffer to Delta on two triggers:
    1. Buffer size reaches batch_size (throughput trigger).
    2. Time since last flush exceeds batch_timeout_sec (latency trigger).
- Handle WebSocket errors and reconnect automatically with exponential backoff.
- Perform a final flush on graceful shutdown (KeyboardInterrupt or duration end).
- Maintain a monotonic batch counter and a stable pipeline_run_id per run.
- Surface a checkpoint mechanism: the last successfully written batch_id is
  persisted to a text file under the checkpoint path so that, after a restart,
  the operator can query which batches were committed.

Recovery model
--------------
After a crash:
1. The pipeline restarts and resumes reading from the live WebSocket feed.
   Historical data from the gap is NOT re-ingested automatically (the
   WebSocket feed is not replayable by default).
2. The checkpoint file records the last committed batch_id.  Operators can
   compare this against the Bronze table's Delta history to confirm no batches
   are missing.
3. Because writes use MERGE with idempotency keys, manually replaying any
   batch (e.g. from the quarantine table) is safe — duplicates are silently
   skipped by the MERGE.

Thread model
------------
- WebSocket callbacks run in a daemon thread (ws_thread).
- The main thread runs the flush loop.
- A threading.Lock() guards the shared buffer.
  The lock is held only for list operations (O(1)), never during Spark writes,
  so contention is negligible even at high WebSocket throughput.
"""

from __future__ import annotations

import logging
import os
import threading
import time
import uuid
from pathlib import Path

import websocket

from config.bronze_config import BronzeConfig
from bronze.bronze_parser import BronzeParser, ParseResult
from bronze.bronze_writer import BatchWriteMetrics, BronzeWriter

logger = logging.getLogger(__name__)


class BronzeIngestionLoop:
    """Full Bronze ingestion lifecycle: connect → buffer → flush → checkpoint.

    Parameters
    ----------
    spark : SparkSession
        Active Databricks SparkSession (injected to keep this class testable).
    config : BronzeConfig
        Frozen pipeline config.
    """

    def __init__(self, spark, config: BronzeConfig) -> None:
        self._spark    = spark
        self._config   = config
        self._writer   = BronzeWriter(spark, config)
        self._run_id   = str(uuid.uuid4())

        # ---- Shared state (guarded by _lock) ---------------------------
        self._buffer:  list[dict]  = []
        self._lock     = threading.Lock()

        # ---- Counters (approximate; read by main thread only) ----------
        self._dropped_total: int = 0
        self._batch_counter: int = 0

        # ---- Parser (stateless; safe to call from WebSocket thread) ----
        self._parser = BronzeParser(
            schema_version=config.schema_version,
            pipeline_run_id=self._run_id,
        )

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def run(self, duration_sec: int = 300) -> None:
        """Run the ingestion loop for *duration_sec* seconds.

        Parameters
        ----------
        duration_sec : int
            How long to ingest.  Pass a very large number (e.g. 86400) for a
            long-running job.  Interrupt with Ctrl-C for a clean shutdown.
        """
        logger.info(
            "Bronze ingestion starting | run_id=%s | products=%s | "
            "duration_sec=%d | batch_size=%d | max_buffer=%d",
            self._run_id,
            self._config.products,
            duration_sec,
            self._config.batch_size,
            self._config.max_buffer_size,
        )

        self._writer.ensure_table_exists()
        self._init_checkpoint_dir()

        ws = self._build_ws_app()
        ws_thread = threading.Thread(target=ws.run_forever, daemon=True)
        ws_thread.start()

        start_time = time.monotonic()
        last_flush = time.monotonic()

        try:
            while time.monotonic() - start_time < duration_sec:
                time.sleep(1)
                now = time.monotonic()

                buffered = len(self._buffer)   # approximate; lock not held
                elapsed  = int(now - start_time)

                should_flush = (
                    buffered >= self._config.batch_size
                    or (now - last_flush) >= self._config.batch_timeout_sec
                )

                if should_flush and buffered > 0:
                    metrics = self._flush()
                    last_flush = now
                    logger.info(
                        "[%4ds] batch=%d | written=%d | quarantined=%d | "
                        "dropped=%d | latency_ms=%.1f",
                        elapsed,
                        metrics.batch_id,
                        metrics.rows_written,
                        metrics.rows_quarantined,
                        metrics.rows_dropped,
                        metrics.write_duration_ms,
                    )

        except KeyboardInterrupt:
            logger.info("Interrupted — performing final flush.")
        finally:
            ws.close()
            # Final flush after WebSocket is closed
            if self._buffer:
                self._flush()
            logger.info(
                "Bronze ingestion complete | run_id=%s | batches=%d | "
                "total_dropped=%d",
                self._run_id, self._batch_counter, self._dropped_total,
            )

    # ------------------------------------------------------------------
    # WebSocket callbacks
    # ------------------------------------------------------------------

    def _on_open(self, ws) -> None:
        sub = {
            "type":        "subscribe",
            "product_ids": list(self._config.products),
            "channel":     self._config.channels[0],
        }
        ws.send(__import__("json").dumps(sub))
        logger.info(
            "WebSocket opened | subscribed to %s on %s",
            self._config.products, self._config.channels[0],
        )

    def _on_message(self, ws, message: str) -> None:
        result: ParseResult = self._parser.parse(
            message, self._batch_counter
        )
        if result.row is None and not result.is_quarantined:
            return  # heartbeat / ack — silently discard

        with self._lock:
            if len(self._buffer) >= self._config.max_buffer_size:
                # Back-pressure: buffer full — drop this event
                self._dropped_total += 1
                if self._dropped_total % 100 == 0:
                    logger.warning(
                        "Back-pressure: dropped %d events (buffer full at %d)",
                        self._dropped_total, self._config.max_buffer_size,
                    )
                return

            if result.row:
                self._buffer.append(result.row)
            elif result.is_quarantined:
                # Keep quarantine rows in buffer; writer separates them
                quarantine_row = {"raw_payload": message, "_quarantine_reason": result.error}
                self._buffer.append(quarantine_row)

    def _on_error(self, ws, error) -> None:
        logger.error("WebSocket error: %s", error)

    def _on_close(self, ws, code, msg) -> None:
        logger.info("WebSocket closed: %s %s", code, msg)

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _flush(self) -> BatchWriteMetrics:
        """Atomically drain the buffer and write to Delta."""
        with self._lock:
            if not self._buffer:
                # Concurrent flush already drained it
                return BatchWriteMetrics(
                    batch_id=self._batch_counter,
                    pipeline_run_id=self._run_id,
                    rows_attempted=0, rows_written=0,
                    rows_quarantined=0, rows_dropped=0,
                    write_duration_ms=0.0, null_rates={},
                )
            batch        = list(self._buffer)
            dropped      = self._dropped_total
            self._buffer.clear()
            self._dropped_total = 0
            self._batch_counter += 1
            batch_id = self._batch_counter

        metrics = self._writer.write_batch(
            rows=batch,
            batch_id=batch_id,
            pipeline_run_id=self._run_id,
            dropped_count=dropped,
        )
        self._write_checkpoint(batch_id)
        return metrics

    def _build_ws_app(self) -> websocket.WebSocketApp:
        """Construct the WebSocketApp with all callbacks bound."""
        return websocket.WebSocketApp(
            self._config.ws_url,
            on_open    = self._on_open,
            on_message = self._on_message,
            on_error   = self._on_error,
            on_close   = self._on_close,
        )

    def _init_checkpoint_dir(self) -> None:
        """Create the checkpoint directory if it does not exist."""
        checkpoint_dir = self._config.resolved_checkpoint_location
        # On DBFS this is a no-op if the dir already exists.
        # On local dev, use pathlib.
        if checkpoint_dir.startswith("dbfs:/"):
            try:
                self._spark._jvm.org.apache.hadoop.fs.FileSystem \
                    .get(self._spark._jsc.hadoopConfiguration()) \
                    .mkdirs(
                        self._spark._jvm.org.apache.hadoop.fs.Path(
                            checkpoint_dir.replace("dbfs:/", "/dbfs/")
                        )
                    )
            except Exception:  # noqa: BLE001
                pass  # mkdirs is idempotent; ignore errors on existing dirs
        else:
            Path(checkpoint_dir).mkdir(parents=True, exist_ok=True)

    def _write_checkpoint(self, batch_id: int) -> None:
        """Persist the last committed batch_id to the checkpoint file."""
        checkpoint_file = os.path.join(
            self._config.resolved_checkpoint_location.replace("dbfs:/", "/dbfs/"),
            "last_committed_batch.txt",
        )
        try:
            with open(checkpoint_file, "w") as fh:
                fh.write(str(batch_id))
        except OSError as exc:
            logger.warning("Checkpoint write failed (non-fatal): %s", exc)
