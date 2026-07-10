"""Small reusable audit-record builder."""
from dataclasses import dataclass, asdict
from datetime import datetime, timezone

@dataclass(frozen=True)
class AuditRecord:
    batch_id: str
    layer: str
    status: str
    row_count: int
    message: str = ""
    recorded_at: str = ""

def make_audit_record(batch_id, layer, status, row_count, message=""):
    return asdict(AuditRecord(batch_id, layer, status, int(row_count), message,
                              datetime.now(timezone.utc).isoformat()))
