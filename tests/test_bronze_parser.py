"""
tests/test_bronze_parser.py
============================
Unit tests for BronzeParser.

100% coverage target for the parser module.
All tests are pure Python — no Spark required.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone

import pytest

from bronze.bronze_parser import BronzeParser, ParseResult

# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

SCHEMA_VERSION  = "2.0.0"
PIPELINE_RUN_ID = "test-run-001"


@pytest.fixture()
def parser() -> BronzeParser:
    return BronzeParser(
        schema_version=SCHEMA_VERSION,
        pipeline_run_id=PIPELINE_RUN_ID,
    )


def _market_trades_msg(
    product_id: str = "BTC-USD",
    price: str = "65000.00",
    size: str = "0.001",
    side: str = "buy",
    trade_id: int = 123456,
    sequence: int = 999,
) -> str:
    """Return a realistic Coinbase Advanced Trade market_trades WS message."""
    return json.dumps({
        "channel":    "market_trades",
        "client_id":  "",
        "timestamp":  "2024-01-15T12:00:00.123456Z",
        "sequence_num": sequence,
        "sequence":   sequence,
        "events": [
            {
                "type": "update",
                "trades": [
                    {
                        "trade_id":   trade_id,
                        "product_id": product_id,
                        "price":      price,
                        "size":       size,
                        "side":       side,
                        "time":       "2024-01-15T12:00:00.000Z",
                        "trade_type": "FILL",
                    }
                ],
            }
        ],
    })


def _ticker_msg(product_id: str = "BTC-USD") -> str:
    """Return a realistic Coinbase ticker WS message."""
    return json.dumps({
        "channel":    "ticker",
        "sequence":   42,
        "product_id": product_id,
        "time":       "2024-01-15T12:00:01.000Z",
        "price":      "65001.00",
        "best_bid":   "65000.00",
        "best_ask":   "65002.00",
        "volume_24h": "1234.56",
    })


# ---------------------------------------------------------------------------
# Happy-path tests
# ---------------------------------------------------------------------------

class TestParseMarketTrades:

    def test_returns_valid_row(self, parser):
        raw = _market_trades_msg()
        result = parser.parse(raw, batch_id=1)

        assert isinstance(result, ParseResult)
        assert result.row is not None
        assert not result.is_quarantined

    def test_product_id_extracted(self, parser):
        result = parser.parse(_market_trades_msg(product_id="ETH-USD"), batch_id=1)
        assert result.row["product_id"] == "ETH-USD"

    def test_price_extracted_as_string(self, parser):
        result = parser.parse(_market_trades_msg(price="65000.12345678"), batch_id=1)
        # Price must be STRING at Bronze — no float coercion
        assert isinstance(result.row["price"], str)
        assert result.row["price"] == "65000.12345678"

    def test_trade_id_extracted_as_int(self, parser):
        result = parser.parse(_market_trades_msg(trade_id=987654), batch_id=1)
        assert result.row["trade_id"] == 987654
        assert isinstance(result.row["trade_id"], int)

    def test_side_extracted(self, parser):
        result = parser.parse(_market_trades_msg(side="sell"), batch_id=1)
        assert result.row["side"] == "sell"

    def test_event_time_is_datetime(self, parser):
        result = parser.parse(_market_trades_msg(), batch_id=1)
        assert isinstance(result.row["event_time"], datetime)

    def test_event_time_is_utc(self, parser):
        result = parser.parse(_market_trades_msg(), batch_id=1)
        et = result.row["event_time"]
        assert et.tzinfo is not None
        assert et.utcoffset().total_seconds() == 0

    def test_partition_date_matches_event_time(self, parser):
        result = parser.parse(_market_trades_msg(), batch_id=1)
        et: datetime = result.row["event_time"]
        assert result.row["_partition_date"] == et.strftime("%Y-%m-%d")

    def test_audit_columns_populated(self, parser):
        result = parser.parse(_market_trades_msg(), batch_id=7)
        row = result.row
        assert row["_schema_version"]  == SCHEMA_VERSION
        assert row["_pipeline_run_id"] == PIPELINE_RUN_ID
        assert row["_batch_id"]        == 7
        assert isinstance(row["_ingest_timestamp"], datetime)

    def test_raw_payload_preserved(self, parser):
        raw = _market_trades_msg()
        result = parser.parse(raw, batch_id=1)
        assert result.row["raw_payload"] == raw

    def test_channel_populated(self, parser):
        result = parser.parse(_market_trades_msg(), batch_id=1)
        assert result.row["channel"] == "market_trades"


class TestParseTicker:

    def test_ticker_channel_accepted(self, parser):
        result = parser.parse(_ticker_msg(), batch_id=1)
        assert result.row is not None
        assert not result.is_quarantined

    def test_ticker_best_bid_extracted(self, parser):
        result = parser.parse(_ticker_msg(), batch_id=1)
        assert result.row["best_bid"] == "65000.00"

    def test_ticker_best_ask_extracted(self, parser):
        result = parser.parse(_ticker_msg(), batch_id=1)
        assert result.row["best_ask"] == "65002.00"


# ---------------------------------------------------------------------------
# Discard / filter tests
# ---------------------------------------------------------------------------

class TestDiscardedMessages:

    def test_heartbeat_discarded(self, parser):
        raw = json.dumps({"channel": "heartbeats", "sequence": 1})
        result = parser.parse(raw, batch_id=1)
        assert result.row is None
        assert not result.is_quarantined

    def test_subscriptions_discarded(self, parser):
        raw = json.dumps({"channel": "subscriptions", "type": "subscriptions"})
        result = parser.parse(raw, batch_id=1)
        assert result.row is None
        assert not result.is_quarantined

    def test_unknown_channel_discarded(self, parser):
        raw = json.dumps({"channel": "l2_data", "sequence": 1})
        result = parser.parse(raw, batch_id=1)
        assert result.row is None


# ---------------------------------------------------------------------------
# Quarantine / error tests
# ---------------------------------------------------------------------------

class TestQuarantinedMessages:

    def test_invalid_json_quarantined(self, parser):
        result = parser.parse("not json at all {{{", batch_id=1)
        assert result.row is None
        assert result.is_quarantined
        assert result.error is not None

    def test_missing_product_id_quarantined(self, parser):
        msg = json.dumps({
            "channel": "market_trades",
            "events": [{"trades": [{"price": "100", "size": "1"}]}],
        })
        result = parser.parse(msg, batch_id=1)
        assert result.is_quarantined

    def test_quarantine_error_message_populated(self, parser):
        result = parser.parse("{{bad json", batch_id=1)
        assert "JSON" in result.error or "decode" in result.error.lower()


# ---------------------------------------------------------------------------
# Edge cases
# ---------------------------------------------------------------------------

class TestEdgeCases:

    def test_null_price_becomes_empty_string(self, parser):
        msg = json.dumps({
            "channel": "market_trades",
            "sequence": 1,
            "events": [{"trades": [{
                "product_id": "BTC-USD",
                "price": None,
                "size": "0.1",
                "time": "2024-01-15T12:00:00.000Z",
                "trade_id": 1,
            }]}],
        })
        result = parser.parse(msg, batch_id=1)
        # price=None maps to "" (empty string) not Python None
        assert result.row["price"] == ""

    def test_non_integer_sequence_becomes_none(self, parser):
        raw = json.dumps({
            "channel":  "market_trades",
            "sequence": "not-an-int",
            "events": [{"trades": [{
                "product_id": "BTC-USD",
                "price": "100",
                "size": "1",
                "time": "2024-01-15T12:00:00.000Z",
                "trade_id": 1,
            }]}],
        })
        result = parser.parse(raw, batch_id=1)
        assert result.row["sequence"] is None

    def test_malformed_timestamp_falls_back_to_ingest_date(self, parser):
        msg = json.dumps({
            "channel": "market_trades",
            "sequence": 1,
            "events": [{"trades": [{
                "product_id": "BTC-USD",
                "price": "100",
                "size": "1",
                "time": "THIS-IS-NOT-A-DATE",
                "trade_id": 1,
            }]}],
        })
        result = parser.parse(msg, batch_id=1)
        # Should not quarantine — falls back to ingest date for partition
        assert result.row is not None
        assert result.row["_partition_date"] is not None
        assert not result.is_quarantined

    def test_empty_string_input_quarantined(self, parser):
        result = parser.parse("", batch_id=1)
        assert result.is_quarantined

    def test_batch_id_stamped_on_row(self, parser):
        result = parser.parse(_market_trades_msg(), batch_id=42)
        assert result.row["_batch_id"] == 42

    def test_parser_is_stateless_across_calls(self, parser):
        """Calling parse() N times should not affect subsequent results."""
        for i in range(10):
            r = parser.parse(_market_trades_msg(trade_id=i), batch_id=i)
            assert r.row["_batch_id"] == i
