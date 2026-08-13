"""
Central configuration for the micro-batch pipeline.

Local execution uses the data/ directory by default.
Databricks can override the base path through MICRO_BATCH_BASE_PATH,
for example a Unity Catalog Volume path.
"""

import os
from dataclasses import dataclass, field
from pathlib import Path


@dataclass
class PipelineConfig:
    # ------------------------------------------------------------------
    # Storage
    # ------------------------------------------------------------------
    base_path: Path = field(
        default_factory=lambda: Path(
            os.getenv("MICRO_BATCH_BASE_PATH", "data")
        )
    )

    landing_path: Path = field(init=False)
    bronze_path: Path = field(init=False)
    silver_path: Path = field(init=False)
    gold_path: Path = field(init=False)
    target_table_path: Path = field(init=False)
    batch_tracker_path: Path = field(init=False)
    reconciliation_log_path: Path = field(init=False)

    # ------------------------------------------------------------------
    # Idempotency
    # ------------------------------------------------------------------
    natural_key_cols: tuple = ("event_id",)

    # ------------------------------------------------------------------
    # Retry behaviour
    # ------------------------------------------------------------------
    max_task_retries: int = 3
    retry_backoff_seconds: float = 1.5

    def __post_init__(self):
        self.landing_path = self.base_path / "landing"

        self.bronze_path = (
            self.base_path / "delta" / "bronze_events"
        )

        self.silver_path = (
            self.base_path / "delta" / "silver_events"
        )

        self.target_table_path = self.silver_path

        self.gold_path = (
            self.base_path / "delta" / "gold_device_metrics"
        )

        self.batch_tracker_path = (
            self.base_path / "delta" / "batch_tracker"
        )

        self.reconciliation_log_path = (
            self.base_path / "logs" / "reconciliation.jsonl"
        )

        # Local filesystem needs directories created explicitly.
        # Databricks /Volumes paths are managed by the platform.
        if not str(self.base_path).startswith("/Volumes"):
            for path in [
                self.landing_path,
                self.bronze_path,
                self.silver_path,
                self.gold_path,
                self.batch_tracker_path.parent,
                self.reconciliation_log_path.parent,
            ]:
                path.mkdir(parents=True, exist_ok=True)