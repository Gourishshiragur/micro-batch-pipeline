"""
Central configuration for the micro-batch pipeline.

Kept as a plain dataclass (rather than a YAML/JSON loader) so the project
runs out of the box with zero external config wiring, while still being
easy to swap for env-var or file-based config in a real deployment.
"""
from dataclasses import dataclass, field
from pathlib import Path


@dataclass
class PipelineConfig:
    # Storage paths (local filesystem for this project; swap for ADLS/S3 paths in prod)
    base_path: Path = Path("data")
    landing_path: Path = field(init=False)
    target_table_path: Path = field(init=False)
    batch_tracker_path: Path = field(init=False)
    reconciliation_log_path: Path = field(init=False)

    # Idempotency / natural key definition
    natural_key_cols: tuple = ("device_id", "event_timestamp")

    # Retry behaviour
    max_task_retries: int = 3
    retry_backoff_seconds: float = 1.5  # exponential base

    def __post_init__(self):
        self.landing_path = self.base_path / "landing"
        self.target_table_path = self.base_path / "delta" / "target_events"
        self.batch_tracker_path = self.base_path / "delta" / "batch_tracker"
        self.reconciliation_log_path = self.base_path / "logs" / "reconciliation.jsonl"

        if not str(self.base_path).startswith("/Volumes"):
            for p in [
                self.landing_path,
                self.target_table_path.parent,
                self.reconciliation_log_path.parent,
            ]:
                p.mkdir(parents=True, exist_ok=True)