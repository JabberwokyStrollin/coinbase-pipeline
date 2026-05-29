"""
config/bronze_config.py
=======================
Centralised, immutable configuration for the Bronze ingestion layer.

All tuneable knobs live here. Callers import the singleton BronzeConfig
and never hard-code paths, thresholds, or field names.

Design notes
------------
- frozen=True dataclass: config is immutable after construction.
- Every default is documented with *why*, not just *what*.
- Paths use {env} tokens so the same class works across dev/staging/prod.
- Pre-built singleton configs at bottom cover all three environments.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Final


# ---------------------------------------------------------------------------
# Enumerations
# ---------------------------------------------------------------------------

class Environment(str, Enum):
    DEV     = "dev"
    STAGING = "staging"
    PROD    = "prod"


# ---------------------------------------------------------------------------
# Field name constants  (prevent typo-driven silent data loss)
# ---------------------------------------------------------------------------

class BronzeField:
    """Canonical column names in the Bronze Delta table."""

    # ---- Structured payload fields ----
    PRODUCT_ID:    Final = "product_id"
    SEQUENCE:      Final = "sequence"
    EVENT_TIME:    Final = "event_time"       # cast TimestampType from raw "time" string
    PRICE:         Final = "price"
    LAST_SIZE:     Final = "last_size"
    BEST_BID:      Final = "best_bid"
    BEST_BID_SIZE: Final = "best_bid_size"
    BEST_ASK:      Final = "best_ask"
    BEST_ASK_SIZE: Final = "best_ask_size"
    SIDE:          Final = "side"
    OPEN_24H:      Final = "open_24h"
    VOLUME_24H:    Final = "volume_24h"
    LOW_24H:       Final = "low_24h"
    HIGH_24H:      Final = "high_24h"
    VOLUME_30D:    Final = "volume_30d"
    TRADE_ID:      Final = "trade_id"
    TYPE:          Final = "type"
    CHANNEL:       Final = "channel"

    # ---- Raw envelope (kept for Silver re-parse safety net) ----
    RAW_PAYLOAD:   Final = "raw_payload"

    # ---- Bronze audit / lineage columns (prefixed _ by convention) ----
    INGEST_TIMESTAMP: Final = "_ingest_timestamp"
    SCHEMA_VERSION:   Final = "_schema_version"
    PIPELINE_RUN_ID:  Final = "_pipeline_run_id"
    BATCH_ID:         Final = "_batch_id"
    PARTITION_DATE:   Final = "_partition_date"   # derived from event_time

    # ---- Deduplication key (composite; see IDEMPOTENCY_COLUMNS) ----
    # product_id + trade_id + sequence together uniquely identify a
    # market_trades event in the Coinbase Advanced Trade WebSocket feed.


# ---------------------------------------------------------------------------
# Core config dataclass
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class BronzeConfig:
    """All configuration for the Bronze ingestion layer.

    Parameters
    ----------
    env
        Target environment.
    storage_root
        Root DBFS / cloud-storage URI.  All sub-paths are derived from this.
    products
        Coinbase product IDs to subscribe to (e.g. ["BTC-USD", "ETH-USD"]).
    channels
        WebSocket channels to subscribe to.  "market_trades" carries the
        trade_id that anchors deduplication; "ticker" provides NBBO data.
    ws_url
        Coinbase Advanced Trade WebSocket endpoint.
    batch_size
        Flush when the in-memory buffer reaches this many events.
        50 is conservative; tune upward for higher-throughput environments.
        Upper-bounds memory usage: ~2 KB/event × batch_size bytes peak.
    batch_timeout_sec
        Flush even if buffer is not full after this many seconds.  Prevents
        events from sitting in memory during low-volume periods.
    max_buffer_size
        Hard cap on the in-memory buffer.  If the writer falls behind the
        WebSocket feed, new events are dropped (logged + counted) rather
        than allowing unbounded memory growth.  This is the primary
        back-pressure safety valve.
    checkpoint_location
        Persisted checkpoint path.  MUST be durable storage (DBFS / cloud),
        never /tmp — /tmp is lost on cluster restart, destroying recovery.
    schema_version
        Monotonically increasing tag written to every row so downstream
        consumers can detect schema evolution without inspecting Delta history.
    watermark_delay
        Late-arrival tolerance stamped on the Bronze table for downstream
        streaming consumers.  10 minutes is conservative for WebSocket feeds
        where late delivery is rare.
    idempotency_key_columns
        Columns forming the composite natural key for deduplication in the
        Delta MERGE exactly-once write.
    partition_columns
        Delta partition columns.  Date-only partitioning avoids the "too many
        small partitions" problem caused by hour or minute partitioning on
        moderate-volume feeds.
    max_retries
        Write retry count on transient Delta / network errors.
    retry_backoff_sec
        Base backoff in seconds between retries (doubles each attempt).
    enable_change_data_feed
        Enables Delta CDF so Silver can use incremental streaming reads.
    target_file_size_mb
        Target file size for OPTIMIZE runs (Databricks default 128 MB).
    """

    env:                    Environment = Environment.DEV

    # Storage paths
    storage_root:           str         = "dbfs:/coinbase_pipeline"

    # WebSocket source
    products:               tuple[str, ...] = ("BTC-USD", "ETH-USD")
    channels:               tuple[str, ...] = ("market_trades",)
    ws_url:                 str         = "wss://advanced-trade-ws.coinbase.com"

    # Micro-batch knobs
    batch_size:             int         = 50
    batch_timeout_sec:      int         = 10
    max_buffer_size:        int         = 10_000   # back-pressure hard cap

    # Checkpointing (durable — never /tmp)
    checkpoint_location:    str | None  = None     # None → derived

    # Metadata
    schema_version:         str         = "2.0.0"
    watermark_delay:        str         = "10 minutes"

    # Idempotency
    idempotency_key_columns: tuple[str, ...] = (
        BronzeField.PRODUCT_ID,
        BronzeField.TRADE_ID,
        BronzeField.SEQUENCE,
    )

    # Delta layout
    partition_columns:      tuple[str, ...] = (BronzeField.PARTITION_DATE,)
    target_file_size_mb:    int             = 128
    enable_change_data_feed: bool           = True
    auto_optimize:          bool            = True

    # Resilience
    max_retries:            int         = 3
    retry_backoff_sec:      float       = 5.0

    # ---------------------------------------------------------------------------
    # Derived properties
    # ---------------------------------------------------------------------------

    @property
    def bronze_table_name(self) -> str:
        return f"coinbase_{self.env.value}.bronze.market_trades"

    @property
    def bronze_table_path(self) -> str:
        return f"{self.storage_root}/{self.env.value}/bronze/market_trades"

    @property
    def resolved_checkpoint_location(self) -> str:
        if self.checkpoint_location:
            return self.checkpoint_location
        # Under storage_root so it survives cluster restarts
        return f"{self.storage_root}/{self.env.value}/checkpoints/bronze/market_trades"

    @property
    def quarantine_path(self) -> str:
        return f"{self.storage_root}/{self.env.value}/quarantine/bronze/market_trades"

    @property
    def table_properties(self) -> dict[str, str]:
        props: dict[str, str] = {
            "delta.autoOptimize.optimizeWrite":      str(self.auto_optimize).lower(),
            "delta.autoOptimize.autoCompact":        str(self.auto_optimize).lower(),
            "delta.targetFileSize":                  str(self.target_file_size_mb * 1024 * 1024),
        }
        if self.enable_change_data_feed:
            props["delta.enableChangeDataFeed"] = "true"
        return props


# ---------------------------------------------------------------------------
# Pre-built singletons
# ---------------------------------------------------------------------------

DEV_CONFIG = BronzeConfig(env=Environment.DEV)

STAGING_CONFIG = BronzeConfig(
    env=Environment.STAGING,
    storage_root="abfss://datalake@<account>.dfs.core.windows.net/coinbase_pipeline",
    batch_size=200,
    batch_timeout_sec=15,
    max_buffer_size=50_000,
    max_retries=5,
)

PROD_CONFIG = BronzeConfig(
    env=Environment.PROD,
    storage_root="abfss://datalake@<account>.dfs.core.windows.net/coinbase_pipeline",
    products=("BTC-USD", "ETH-USD", "SOL-USD", "DOGE-USD"),
    channels=("market_trades", "ticker"),
    batch_size=500,
    batch_timeout_sec=10,
    max_buffer_size=100_000,
    max_retries=5,
    retry_backoff_sec=10.0,
)

_ENV_MAP: dict[Environment, BronzeConfig] = {
    Environment.DEV:     DEV_CONFIG,
    Environment.STAGING: STAGING_CONFIG,
    Environment.PROD:    PROD_CONFIG,
}


def get_config(env: str | Environment = Environment.DEV) -> BronzeConfig:
    """Return the config singleton for *env*, accepting both str and enum."""
    if isinstance(env, str):
        env = Environment(env.lower())
    return _ENV_MAP[env]
