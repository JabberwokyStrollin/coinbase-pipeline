"""
bronze/bronze_parser.py
=======================
Stateless parser: raw WebSocket JSON string → structured Bronze Row.

Responsibilities
----------------
- Parse one raw Coinbase Advanced Trade WebSocket message.
- Extract all known fields into the Bronze schema.
- Build the audit envelope (_ingest_timestamp, _schema_version, etc.).
- On parse failure: return a quarantine row instead of raising.
  The caller decides whether to write quarantine rows to a DLQ or discard.

Design decisions
----------------
- This module has ZERO Spark dependencies.  It operates on plain Python dicts
  and datetime objects.  This makes it unit-testable without a SparkContext
  and executable in the WebSocket thread without importing PySpark.
- event_time is parsed here from the ISO-8601 "time" string so that the
  Bronze row carries a proper TimestampType column.  The raw string is also
  preserved in raw_payload so Silver can re-parse if the format changes.
- trade_id and sequence are cast to int here because they are integer types
  in the Coinbase API contract.  A cast failure is treated as null (logged),
  not as a hard error.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

logger = logging.getLogger(__name__)

# Channels whose events carry structured trade data we want to ingest.
_INGESTIBLE_CHANNELS: frozenset[str] = frozenset({"market_trades", "ticker"})


@dataclass(frozen=True)
class ParseResult:
    """Output of BronzeParser.parse().

    Attributes
    ----------
    row : dict | None
        Structured Bronze row ready for createDataFrame(), or None if the
        message should be silently discarded (e.g. heartbeat, subscription ack).
    is_quarantined : bool
        True when the message was parseable JSON but failed field extraction.
        The caller should route this to the quarantine Delta table.
    error : str | None
        Human-readable parse error description if is_quarantined is True.
    """
    row:            dict[str, Any] | None
    is_quarantined: bool  = False
    error:          str | None = None


class BronzeParser:
    """Parses raw Coinbase WebSocket messages into Bronze schema rows.

    Parameters
    ----------
    schema_version : str
        Version tag to stamp on every row (from BronzeConfig.schema_version).
    pipeline_run_id : str
        Run-level UUID stamped on every row for audit and replay correlation.
    """

    def __init__(self, schema_version: str, pipeline_run_id: str) -> None:
        self._schema_version   = schema_version
        self._pipeline_run_id  = pipeline_run_id

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def parse(self, raw: str, batch_id: int) -> ParseResult:
        """Parse one raw WebSocket message.

        Parameters
        ----------
        raw : str
            Raw JSON string from the WebSocket on_message callback.
        batch_id : int
            Monotonically increasing batch counter from the ingestion loop.
            Written to _batch_id for batch-level correlation.

        Returns
        -------
        ParseResult
            row=None  → discard silently (heartbeat, subscription ack, etc.)
            row=dict  → valid Bronze row for createDataFrame()
            is_quarantined=True → failed extraction; route to DLQ
        """
        # ---- 1. JSON decode -------------------------------------------
        try:
            msg: dict[str, Any] = json.loads(raw)
        except (json.JSONDecodeError, ValueError) as exc:
            logger.warning("Bronze parse: invalid JSON | error=%s | raw=%r", exc, raw[:200])
            return ParseResult(
                row=None,
                is_quarantined=True,
                error=f"JSON decode error: {exc}",
            )

        # ---- 2. Channel filter ----------------------------------------
        # Discard subscription acks, heartbeats, and other control messages.
        channel = msg.get("channel", "")
        if channel not in _INGESTIBLE_CHANNELS:
            logger.debug("Bronze parse: discarding channel=%s", channel)
            return ParseResult(row=None)

        # ---- 3. Event extraction (one message may carry N events) ------
        # The Advanced Trade WS wraps events in a list under "events".
        # We flatten to individual trade/ticker rows here.
        events: list[dict] = msg.get("events", [])
        if not events:
            # Some messages have top-level fields (legacy ticker format).
            events = [msg]

        # For simplicity, parse only the first event per message.
        # A production system would return a list of ParseResults and
        # the caller would extend the buffer.  Single-event messages are
        # the norm for market_trades on the Advanced Trade feed.
        event = events[0] if events else msg
        trades: list[dict] = event.get("trades", [event])
        trade = trades[0] if trades else event

        # ---- 4. Field extraction ---------------------------------------
        ingest_ts = datetime.now(timezone.utc)

        try:
            event_time = self._parse_timestamp(
                trade.get("time") or msg.get("time")
            )
            partition_date = (
                event_time.strftime("%Y-%m-%d")
                if event_time
                else ingest_ts.strftime("%Y-%m-%d")
            )

            row: dict[str, Any] = {
                # ---- payload fields ----
                "product_id":    trade.get("product_id") or msg.get("product_id"),
                "channel":       channel,
                "type":          trade.get("trade_type") or msg.get("type"),
                "sequence":      self._safe_int(msg.get("sequence")),
                "event_time":    event_time,
                "price":         str(trade.get("price") or ""),
                "last_size":     str(trade.get("size") or trade.get("last_size") or ""),
                "side":          trade.get("side"),
                "trade_id":      self._safe_int(trade.get("trade_id")),
                "best_bid":      str(msg.get("best_bid") or ""),
                "best_bid_size": str(msg.get("best_bid_size") or ""),
                "best_ask":      str(msg.get("best_ask") or ""),
                "best_ask_size": str(msg.get("best_ask_size") or ""),
                "open_24h":      str(msg.get("open_24h") or ""),
                "volume_24h":    str(msg.get("volume_24h") or ""),
                "low_24h":       str(msg.get("low_24h") or ""),
                "high_24h":      str(msg.get("high_24h") or ""),
                "volume_30d":    str(msg.get("volume_30d") or ""),
                # ---- envelope ----
                "raw_payload":        raw,
                "_ingest_timestamp":  ingest_ts,
                "_schema_version":    self._schema_version,
                "_pipeline_run_id":   self._pipeline_run_id,
                "_batch_id":          batch_id,
                "_partition_date":    partition_date,
            }

            # Validate the minimum required fields
            if not row["product_id"]:
                return ParseResult(
                    row=None,
                    is_quarantined=True,
                    error="Missing required field: product_id",
                )

        except Exception as exc:  # noqa: BLE001
            logger.exception("Bronze parse: field extraction failed | error=%s", exc)
            return ParseResult(
                row=None,
                is_quarantined=True,
                error=f"Field extraction error: {exc}",
            )

        return ParseResult(row=row)

    # ------------------------------------------------------------------
    # Private helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _parse_timestamp(value: str | None) -> datetime | None:
        """Parse an ISO-8601 string to a timezone-aware datetime, or None."""
        if not value:
            return None
        try:
            # Python 3.11+: datetime.fromisoformat handles Z suffix.
            # For 3.9/3.10 compatibility we normalise Z → +00:00.
            normalised = value.replace("Z", "+00:00")
            return datetime.fromisoformat(normalised)
        except (ValueError, TypeError) as exc:
            logger.debug("Bronze parse: unparseable timestamp %r | %s", value, exc)
            return None

    @staticmethod
    def _safe_int(value: Any) -> int | None:
        """Cast to int, returning None on failure without raising."""
        if value is None:
            return None
        try:
            return int(value)
        except (TypeError, ValueError):
            return None
