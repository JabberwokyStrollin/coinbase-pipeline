# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze Ingestion — Coinbase Advanced Trade WebSocket → Delta Lake
# MAGIC
# MAGIC **Layer:** Bronze (raw ingest)
# MAGIC **Pipeline:** coinbase-pipeline
# MAGIC **Schema version:** 2.0.0
# MAGIC
# MAGIC ## What this notebook does
# MAGIC
# MAGIC 1. Opens a WebSocket connection to the Coinbase Advanced Trade feed.
# MAGIC 2. Subscribes to `market_trades` (and optionally `ticker`) for configured product pairs.
# MAGIC 3. Parses each message into a structured Bronze schema row.
# MAGIC 4. Buffers rows in memory with a hard back-pressure cap (`max_buffer_size`).
# MAGIC 5. Flushes to Delta on two triggers: buffer-full (`batch_size`) or timeout (`batch_timeout_sec`).
# MAGIC 6. Writes using **Delta MERGE** keyed on `(product_id, trade_id, sequence)` — exactly-once.
# MAGIC 7. Routes parse failures and quality violations to a quarantine Delta table.
# MAGIC 8. Persists a checkpoint file (last committed batch_id) for recovery.
# MAGIC
# MAGIC ## Key scalability properties demonstrated
# MAGIC
# MAGIC | Property | Implementation |
# MAGIC |---|---|
# MAGIC | **Exactly-once** | Delta MERGE on natural deduplication key — re-running a batch is a no-op |
# MAGIC | **Back-pressure** | Hard buffer cap (`max_buffer_size`); drops events with metrics rather than OOM |
# MAGIC | **Partitioning** | Date-partitioned on `_partition_date` derived from event time, not ingest time |
# MAGIC | **Watermarking** | `event_time` (TimestampType) stored at Bronze for Silver/Gold window queries |
# MAGIC | **Recovery** | Checkpoint file + Delta history; quarantine table for failed rows |
# MAGIC | **Explicit schema** | Schema never inferred — changes require version bump + migration |
# MAGIC | **Audit lineage** | Every row carries `_ingest_timestamp`, `_pipeline_run_id`, `_batch_id`, `_schema_version` |
# MAGIC | **Idempotent DDL** | `CREATE TABLE IF NOT EXISTS` with all properties set atomically |
# MAGIC | **Retry with backoff** | 3 retries on transient Delta errors with exponential backoff |
# MAGIC | **Quarantine** | Quality failures and write exhaustion go to a separate Delta table, not /dev/null |

# COMMAND ----------

# MAGIC %md ## Cell 1: Install dependencies

# COMMAND ----------

# DBTITLE 1,Install Dependencies
# websocket-client: pure-Python WebSocket implementation (no Java deps)
# delta-spark: Delta Lake Python API (DeltaTable.merge, history, etc.)
# Note: on Databricks Runtime 12.2 LTS+ Delta is pre-installed;
#       delta-spark is included for local testing environments.
%pip install websocket-client delta-spark
dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md ## Cell 2: Configuration

# COMMAND ----------

# DBTITLE 1,Configuration
import sys
sys.path.insert(0, "/Workspace/Repos/<your-name>/coinbase-pipeline")

from config.bronze_config import get_config, Environment

# Change to Environment.STAGING or Environment.PROD for those deployments.
# In Databricks, use a widget for parameterisation:
#   dbutils.widgets.dropdown("env", "dev", ["dev", "staging", "prod"])
#   ENV = dbutils.widgets.get("env")
ENV    = "dev"
config = get_config(ENV)

print(f"Environment     : {config.env.value}")
print(f"Bronze table    : {config.bronze_table_name}")
print(f"Table path      : {config.bronze_table_path}")
print(f"Checkpoint      : {config.resolved_checkpoint_location}")
print(f"Quarantine path : {config.quarantine_path}")
print(f"Products        : {config.products}")
print(f"Batch size      : {config.batch_size}")
print(f"Max buffer      : {config.max_buffer_size}")
print(f"Schema version  : {config.schema_version}")

# COMMAND ----------

# MAGIC %md ## Cell 3: Run ingestion

# COMMAND ----------

# DBTITLE 1,Run Bronze Ingestion
from bronze.bronze_ingestion_loop import BronzeIngestionLoop

loop = BronzeIngestionLoop(spark=spark, config=config)

# duration_sec=300 → 5 minutes, enough to see multiple microbatches
# and at least one cross-batch transaction split for the Gold layer demo.
# For a long-running job, set this to a large number (e.g. 86400).
loop.run(duration_sec=300)

# COMMAND ----------

# MAGIC %md ## Cell 4: Verify Bronze table

# COMMAND ----------

# DBTITLE 1,Verify: Row Counts
spark.sql(f"""
    SELECT
        _partition_date,
        COUNT(*)                                     AS total_rows,
        COUNT(DISTINCT product_id)                   AS products,
        COUNT(DISTINCT _pipeline_run_id)             AS pipeline_runs,
        MIN(event_time)                              AS earliest_event,
        MAX(event_time)                              AS latest_event,
        SUM(CASE WHEN trade_id IS NULL THEN 1 END)   AS null_trade_ids,
        SUM(CASE WHEN price = '' THEN 1 END)         AS empty_prices
    FROM {config.bronze_table_name}
    GROUP BY _partition_date
    ORDER BY _partition_date DESC
""").display()

# COMMAND ----------

# DBTITLE 1,Verify: No Duplicates (idempotency check)
spark.sql(f"""
    SELECT
        product_id, trade_id, sequence,
        COUNT(*) AS occurrences
    FROM {config.bronze_table_name}
    WHERE trade_id IS NOT NULL
    GROUP BY product_id, trade_id, sequence
    HAVING COUNT(*) > 1
""").display()
-- Zero rows = exactly-once is working correctly

# COMMAND ----------

# DBTITLE 1,Verify: Delta History (audit trail)
spark.sql(f"DESCRIBE HISTORY {config.bronze_table_name}").display()

# COMMAND ----------

# DBTITLE 1,Verify: Quarantine Table
try:
    spark.read.format("delta").load(config.quarantine_path).display()
except Exception:
    print("No quarantine rows written — all events parsed cleanly.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Recovery runbook
# MAGIC
# MAGIC ### After a cluster crash mid-batch
# MAGIC 1. Check the checkpoint file at `{config.resolved_checkpoint_location}/last_committed_batch.txt`
# MAGIC    to find the last committed `batch_id`.
# MAGIC 2. Cross-reference with `DESCRIBE HISTORY {config.bronze_table_name}` to confirm the
# MAGIC    Delta version corresponding to that batch committed successfully.
# MAGIC 3. Restart `loop.run()` — it reconnects to the live WebSocket feed.
# MAGIC    Events from the gap are lost (WebSocket is not replayable), which is
# MAGIC    acceptable for Bronze: Silver/Gold use windowed aggregations that tolerate gaps.
# MAGIC 4. If exact gap recovery is required, Coinbase provides a REST API for
# MAGIC    historical fills: `GET /api/v3/brokerage/products/{product_id}/ticker`.
# MAGIC    Backfill rows can be inserted via MERGE — idempotency keys prevent duplicates.
# MAGIC
# MAGIC ### If the Bronze table is corrupted
# MAGIC ```sql
# MAGIC -- Roll back to the last known-good Delta version
# MAGIC RESTORE TABLE {config.bronze_table_name} TO VERSION AS OF <version>;
# MAGIC ```
# MAGIC
# MAGIC ### If the quarantine table has rows
# MAGIC 1. Inspect: `SELECT * FROM delta.\`{config.quarantine_path}\``
# MAGIC 2. Fix the parser bug that caused the quarantine (schema evolution, etc.).
# MAGIC 3. Re-parse from `raw_payload` using the updated parser.
# MAGIC 4. MERGE corrected rows into the main Bronze table.
