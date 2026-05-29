"""
bronze/bronze_schema.py
=======================
Canonical schema definitions for the Bronze layer.

Design decisions
----------------
1. Schema is always explicit — never inferred.  Inference is slow on large
   datasets, can silently widen types between runs, and breaks recovery
   guarantees when the inferred schema changes mid-stream.

2. Raw payload fields use *loosest safe types* (StringType for IDs and
   prices) and are cast to precise types only in Silver.  This ensures
   Bronze never rejects a record due to precision overflow — it captures
   the value as received.

3. The raw_payload STRING column is kept alongside the structured fields
   as a safety net.  If a field is added to the Coinbase feed before the
   Bronze schema is updated, Silver can still parse it from raw_payload
   without re-ingesting.

4. REQUIRED_COLUMNS defines the minimum set that must be non-null for a
   row to be valid.  Used by data quality checks in the writer.
"""

from __future__ import annotations

from pyspark.sql.types import (
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


# ---------------------------------------------------------------------------
# Bronze table schema
# ---------------------------------------------------------------------------

BRONZE_SCHEMA: StructType = StructType([
    # ---- Structured payload fields ----------------------------------------
    # Kept as String where the Coinbase API returns strings (prices, sizes).
    # This avoids lossy float coercion; Silver casts to DecimalType(18,8).
    StructField("product_id",    StringType(),    nullable=False),
    StructField("channel",       StringType(),    nullable=True),
    StructField("type",          StringType(),    nullable=True),
    StructField("sequence",      LongType(),      nullable=True),
    StructField("event_time",    TimestampType(), nullable=True),   # parsed from "time"
    StructField("price",         StringType(),    nullable=True),
    StructField("last_size",     StringType(),    nullable=True),
    StructField("side",          StringType(),    nullable=True),   # "buy" | "sell"
    StructField("trade_id",      LongType(),      nullable=True),
    StructField("best_bid",      StringType(),    nullable=True),
    StructField("best_bid_size", StringType(),    nullable=True),
    StructField("best_ask",      StringType(),    nullable=True),
    StructField("best_ask_size", StringType(),    nullable=True),
    StructField("open_24h",      StringType(),    nullable=True),
    StructField("volume_24h",    StringType(),    nullable=True),
    StructField("low_24h",       StringType(),    nullable=True),
    StructField("high_24h",      StringType(),    nullable=True),
    StructField("volume_30d",    StringType(),    nullable=True),

    # ---- Raw envelope (safety net for schema evolution) -------------------
    StructField("raw_payload",   StringType(),    nullable=False),

    # ---- Bronze audit / lineage columns -----------------------------------
    StructField("_ingest_timestamp", TimestampType(), nullable=False),
    StructField("_schema_version",   StringType(),    nullable=False),
    StructField("_pipeline_run_id",  StringType(),    nullable=False),
    StructField("_batch_id",         LongType(),      nullable=False),

    # ---- Partition key (derived from event_time) --------------------------
    # Stored as STRING "YYYY-MM-DD" rather than DateType because Databricks
    # partition pruning works on string equality and avoids implicit casts.
    StructField("_partition_date",   StringType(),    nullable=False),
])


# ---------------------------------------------------------------------------
# Quality contract constants
# ---------------------------------------------------------------------------

#: Columns that must be non-null for a row to pass quality gate at Bronze.
#: Failures go to quarantine, not to the main table.
REQUIRED_COLUMNS: frozenset[str] = frozenset({
    "product_id",
    "raw_payload",
    "_ingest_timestamp",
    "_partition_date",
    "_schema_version",
    "_pipeline_run_id",
})

#: Columns whose null rate is tracked and emitted as metrics each batch.
MONITORED_COLUMNS: frozenset[str] = frozenset({
    "product_id",
    "sequence",
    "event_time",
    "price",
    "trade_id",
    "best_bid",
    "best_ask",
})


def get_schema() -> StructType:
    """Return a copy of the Bronze schema (prevents external mutation)."""
    return StructType(BRONZE_SCHEMA.fields[:])


def field_names() -> list[str]:
    """Return the ordered list of field names."""
    return [f.name for f in BRONZE_SCHEMA.fields]
