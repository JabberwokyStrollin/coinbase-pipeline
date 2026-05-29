"""
bronze/bronze_writer.py
=======================
Exactly-once Delta writer for the Bronze layer.

Responsibilities
----------------
- Create (or verify) the Bronze Delta table with the correct schema,
  partitioning, and table properties.
- Write a batch of rows using a Delta MERGE (upsert) keyed on the
  idempotency columns.  MERGE guarantees exactly-once semantics:
  re-running a failed batch produces the same table state as running it
  once successfully.
- Quarantine rows that fail the minimum quality contract to a separate
  Delta table rather than silently dropping or failing the batch.
- Emit per-batch metrics (row counts, null rates, write latency) for the
  monitoring layer to consume.
- Wrap writes in a retry loop with exponential backoff to handle transient
  Delta / cloud-storage errors without losing data.

Exactly-once model
------------------
Append-only Delta writes are NOT idempotent by default.  A network
partition after the Delta commit but before the checkpoint is updated can
cause the batch to be re-sent, producing duplicate rows.

This writer uses MERGE (INSERT when NOT MATCHED) keyed on
  (product_id, trade_id, sequence)
which are globally unique per Coinbase WebSocket event.  Reprocessing a
batch that was already committed is a no-op: MERGE silently skips rows
whose key already exists.  This provides exactly-once delivery at the
row level regardless of how many times the batch is retried.

Back-pressure
-------------
The writer does not block the WebSocket thread.  Back-pressure is
enforced at the buffer level in BronzeIngestionLoop: if the buffer
exceeds max_buffer_size, new events are dropped (counted, logged) rather
than OOM-ing the driver.  The writer simply receives whatever the loop
hands it and writes it as fast as Delta allows.
"""

from __future__ import annotations

import logging
import time
import uuid
from dataclasses import dataclass
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config.bronze_config import BronzeConfig, BronzeField
from bronze.bronze_schema import REQUIRED_COLUMNS, get_schema

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Metrics dataclass (returned by each write call for monitoring)
# ---------------------------------------------------------------------------

@dataclass
class BatchWriteMetrics:
    """Per-batch write metrics emitted for the monitoring/alerting layer."""
    batch_id:          int
    pipeline_run_id:   str
    rows_attempted:    int
    rows_written:      int        # matched by MERGE (new rows inserted)
    rows_quarantined:  int
    rows_dropped:      int        # back-pressure drops before write
    write_duration_ms: float
    null_rates:        dict[str, float]  # column → null fraction
    error:             str | None = None


# ---------------------------------------------------------------------------
# Writer
# ---------------------------------------------------------------------------

class BronzeWriter:
    """Writes structured Bronze rows to a Delta table using MERGE.

    Parameters
    ----------
    spark : SparkSession
        Active Spark session.
    config : BronzeConfig
        Frozen pipeline config.
    """

    def __init__(self, spark: SparkSession, config: BronzeConfig) -> None:
        self._spark  = spark
        self._config = config

    # ------------------------------------------------------------------
    # Table lifecycle
    # ------------------------------------------------------------------

    def ensure_table_exists(self) -> None:
        """Create the Bronze Delta table if it does not already exist.

        Idempotent: safe to call every time the pipeline starts.
        Creates the table with the correct schema, partitioning, and all
        table properties (CDF, auto-optimize, target file size) in one DDL
        statement so there is never a window where the table exists but is
        misconfigured.
        """
        schema     = get_schema()
        ddl_fields = ", ".join(
            f"`{f.name}` {f.dataType.simpleString().upper()}"
            + (" NOT NULL" if not f.nullable else "")
            for f in schema.fields
        )
        partition_clause = ", ".join(
            f"`{c}`" for c in self._config.partition_columns
        )
        tblprops = ", ".join(
            f"'{k}' = '{v}'"
            for k, v in self._config.table_properties.items()
        )

        ddl = f"""
            CREATE TABLE IF NOT EXISTS {self._config.bronze_table_name} (
                {ddl_fields}
            )
            USING DELTA
            PARTITIONED BY ({partition_clause})
            LOCATION '{self._config.bronze_table_path}'
            TBLPROPERTIES ({tblprops})
        """
        logger.info("Ensuring Bronze table exists: %s", self._config.bronze_table_name)
        self._spark.sql(ddl)
        logger.info("Bronze table ready.")

    # ------------------------------------------------------------------
    # Write
    # ------------------------------------------------------------------

    def write_batch(
        self,
        rows: list[dict[str, Any]],
        batch_id: int,
        pipeline_run_id: str,
        dropped_count: int = 0,
    ) -> BatchWriteMetrics:
        """Write a batch of parsed rows to the Bronze Delta table.

        Uses MERGE for exactly-once semantics.  Quarantine rows that fail
        the minimum quality contract.  Retries on transient errors.

        Parameters
        ----------
        rows : list[dict]
            Parsed Bronze rows from BronzeParser (already structured dicts).
        batch_id : int
            Monotonically increasing batch counter for this pipeline run.
        pipeline_run_id : str
            Run-level UUID for audit correlation.
        dropped_count : int
            Number of events dropped by back-pressure before reaching the
            writer.  Recorded in metrics; not written to the table.

        Returns
        -------
        BatchWriteMetrics
            Counters and quality metrics for this batch.
        """
        if not rows:
            return BatchWriteMetrics(
                batch_id=batch_id,
                pipeline_run_id=pipeline_run_id,
                rows_attempted=0,
                rows_written=0,
                rows_quarantined=0,
                rows_dropped=dropped_count,
                write_duration_ms=0.0,
                null_rates={},
            )

        start_ms = time.monotonic() * 1000

        # ---- Separate valid rows from quarantine rows ------------------
        valid_rows, quarantine_rows = self._split_quality(rows)

        metrics = BatchWriteMetrics(
            batch_id=batch_id,
            pipeline_run_id=pipeline_run_id,
            rows_attempted=len(rows),
            rows_written=0,
            rows_quarantined=len(quarantine_rows),
            rows_dropped=dropped_count,
            write_duration_ms=0.0,
            null_rates={},
        )

        # ---- Quarantine write (best-effort, non-blocking) --------------
        if quarantine_rows:
            self._write_quarantine(quarantine_rows, batch_id, pipeline_run_id)

        # ---- Main write with retry -------------------------------------
        if valid_rows:
            df = self._spark.createDataFrame(valid_rows, schema=get_schema())
            metrics.null_rates = self._compute_null_rates(df)

            written = self._merge_with_retry(df, batch_id)
            metrics.rows_written = written

        metrics.write_duration_ms = time.monotonic() * 1000 - start_ms
        logger.info(
            "Batch %d written | rows_attempted=%d | rows_written=%d | "
            "quarantined=%d | dropped=%d | duration_ms=%.1f",
            batch_id,
            metrics.rows_attempted,
            metrics.rows_written,
            metrics.rows_quarantined,
            metrics.rows_dropped,
            metrics.write_duration_ms,
        )
        return metrics

    # ------------------------------------------------------------------
    # Private helpers
    # ------------------------------------------------------------------

    def _split_quality(
        self, rows: list[dict[str, Any]]
    ) -> tuple[list[dict], list[dict]]:
        """Separate rows into (valid, quarantine) based on REQUIRED_COLUMNS."""
        valid, quarantine = [], []
        for row in rows:
            missing = [
                col for col in REQUIRED_COLUMNS
                if not row.get(col)
            ]
            if missing:
                row["_quarantine_reason"] = f"Null required columns: {missing}"
                quarantine.append(row)
            else:
                valid.append(row)
        return valid, quarantine

    def _merge_with_retry(self, df: DataFrame, batch_id: int) -> int:
        """Run the MERGE with exponential-backoff retry on transient errors.

        Returns the number of rows inserted (new rows, not matched rows).
        """
        last_exc: Exception | None = None
        backoff = self._config.retry_backoff_sec

        for attempt in range(1, self._config.max_retries + 1):
            try:
                return self._execute_merge(df)
            except Exception as exc:  # noqa: BLE001
                last_exc = exc
                logger.warning(
                    "Bronze MERGE attempt %d/%d failed | batch=%d | error=%s",
                    attempt, self._config.max_retries, batch_id, exc,
                )
                if attempt < self._config.max_retries:
                    time.sleep(backoff)
                    backoff *= 2   # exponential backoff

        # All retries exhausted — write rows to quarantine so data isn't lost
        logger.error(
            "Bronze MERGE failed after %d attempts | batch=%d | "
            "writing %d rows to quarantine | error=%s",
            self._config.max_retries,
            batch_id,
            df.count(),
            last_exc,
        )
        self._emergency_quarantine(df, batch_id, str(last_exc))
        return 0

    def _execute_merge(self, df: DataFrame) -> int:
        """Execute a single Delta MERGE and return the inserted row count."""
        # Build the match condition from idempotency key columns
        match_condition = " AND ".join(
            f"target.`{col}` = source.`{col}`"
            for col in self._config.idempotency_key_columns
        )

        delta_table = DeltaTable.forName(
            self._spark, self._config.bronze_table_name
        )

        # INSERT when NOT MATCHED gives exactly-once semantics:
        # re-running the same batch is a no-op.
        (
            delta_table.alias("target")
            .merge(df.alias("source"), match_condition)
            .whenNotMatchedInsertAll()
            .execute()
        )

        # DeltaTable.merge() does not directly return insert counts in all
        # Databricks runtimes, so we retrieve from the operation metrics.
        history = delta_table.history(1).select(
            "operationMetrics"
        ).collect()
        if history:
            metrics = history[0]["operationMetrics"] or {}
            return int(metrics.get("numTargetRowsInserted", 0))
        return 0

    def _compute_null_rates(self, df: DataFrame) -> dict[str, float]:
        """Compute the null fraction for each monitored column."""
        from bronze.bronze_schema import MONITORED_COLUMNS
        total = df.count()
        if total == 0:
            return {}
        null_counts = df.select([
            F.sum(F.col(c).isNull().cast("int")).alias(c)
            for c in MONITORED_COLUMNS
            if c in df.columns
        ]).collect()
        if not null_counts:
            return {}
        row = null_counts[0].asDict()
        return {col: (count or 0) / total for col, count in row.items()}

    def _write_quarantine(
        self,
        rows: list[dict[str, Any]],
        batch_id: int,
        pipeline_run_id: str,
    ) -> None:
        """Write quarantine rows to the quarantine Delta path (best-effort)."""
        try:
            qdf = self._spark.createDataFrame(rows)
            (
                qdf
                .withColumn("_quarantine_batch_id", F.lit(batch_id))
                .withColumn("_quarantine_run_id", F.lit(pipeline_run_id))
                .withColumn("_quarantine_timestamp", F.current_timestamp())
                .write
                .format("delta")
                .mode("append")
                .save(self._config.quarantine_path)
            )
            logger.info(
                "Quarantine: wrote %d rows | batch=%d | path=%s",
                len(rows), batch_id, self._config.quarantine_path,
            )
        except Exception as exc:  # noqa: BLE001
            # Quarantine write failure must NOT propagate — it would mask the
            # primary write failure and complicate recovery.
            logger.error(
                "Quarantine write failed (rows logged below) | error=%s", exc
            )
            for r in rows[:5]:  # Log a sample for manual recovery
                logger.error("Quarantine row sample: %r", r)

    def _emergency_quarantine(
        self, df: DataFrame, batch_id: int, error_msg: str
    ) -> None:
        """Last-resort: write a DataFrame to quarantine when all MERGE retries fail."""
        try:
            (
                df
                .withColumn("_quarantine_reason", F.lit(f"MERGE exhausted: {error_msg}"))
                .withColumn("_quarantine_batch_id", F.lit(batch_id))
                .withColumn("_quarantine_timestamp", F.current_timestamp())
                .write
                .format("delta")
                .mode("append")
                .save(self._config.quarantine_path + "_emergency")
            )
        except Exception as exc:  # noqa: BLE001
            logger.critical(
                "EMERGENCY QUARANTINE FAILED — data may be lost | "
                "batch=%d | error=%s", batch_id, exc
            )
