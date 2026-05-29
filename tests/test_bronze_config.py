"""
tests/test_bronze_config.py
============================
Unit tests for BronzeConfig — derived properties, immutability, env loading.
"""

from __future__ import annotations
import pytest
from config.bronze_config import BronzeConfig, Environment, get_config


class TestDerivedPaths:

    def test_bronze_table_name_includes_env(self):
        cfg = BronzeConfig(env=Environment.PROD)
        assert "prod" in cfg.bronze_table_name

    def test_bronze_table_path_includes_env(self):
        cfg = BronzeConfig(env=Environment.STAGING)
        assert "staging" in cfg.bronze_table_path

    def test_checkpoint_falls_back_to_storage_root(self):
        cfg = BronzeConfig()
        assert cfg.resolved_checkpoint_location.startswith(cfg.storage_root)

    def test_explicit_checkpoint_respected(self):
        cfg = BronzeConfig(checkpoint_location="/custom/path")
        assert cfg.resolved_checkpoint_location == "/custom/path"

    def test_quarantine_path_under_storage_root(self):
        cfg = BronzeConfig()
        assert cfg.quarantine_path.startswith(cfg.storage_root)


class TestImmutability:

    def test_config_is_frozen(self):
        cfg = BronzeConfig()
        with pytest.raises((AttributeError, TypeError)):
            cfg.batch_size = 9999  # type: ignore[misc]


class TestTableProperties:

    def test_cdf_enabled_when_flag_set(self):
        cfg = BronzeConfig(enable_change_data_feed=True)
        assert cfg.table_properties.get("delta.enableChangeDataFeed") == "true"

    def test_cdf_absent_when_flag_clear(self):
        cfg = BronzeConfig(enable_change_data_feed=False)
        assert "delta.enableChangeDataFeed" not in cfg.table_properties

    def test_auto_optimize_in_properties(self):
        cfg = BronzeConfig(auto_optimize=True)
        props = cfg.table_properties
        assert props["delta.autoOptimize.optimizeWrite"] == "true"


class TestGetConfig:

    def test_get_config_by_string(self):
        cfg = get_config("dev")
        assert cfg.env == Environment.DEV

    def test_get_config_by_enum(self):
        cfg = get_config(Environment.STAGING)
        assert cfg.env == Environment.STAGING

    def test_get_config_case_insensitive(self):
        cfg = get_config("PROD")
        assert cfg.env == Environment.PROD

    def test_invalid_env_raises(self):
        with pytest.raises((ValueError, KeyError)):
            get_config("banana")
