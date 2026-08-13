"""
Generates synthetic telemetry-style batch files under data/landing/, including
deliberately duplicated batch_ids (replays) so the idempotency guarantees can
actually be exercised rather than just asserted.

Usage:
    python src/data_generator/generate_sample_data.py --num-batches 20 --duplicate-rate 0.25
"""
import argparse
import hashlib
import json
import random
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

from faker import Faker

fake = Faker()

DEVICE_POOL = [f"device-{i:04d}" for i in range(1, 51)]


def make_batch(batch_id: str, num_rows: int, base_time: datetime):
    rows = []

    for _ in range(num_rows):
        device_id = random.choice(DEVICE_POOL)
        event_ts = (
            base_time + timedelta(seconds=random.randint(0, 300))
        ).isoformat()

        fuel_level = round(random.uniform(5, 100), 2)
        payload_kg = round(random.uniform(0, 5000), 1)
        fault_code = random.choice(
            [None, None, None, "F001", "F014", "F203"]
        )
        gps_lat = float(fake.latitude())
        gps_lon = float(fake.longitude())

        event_key = (
            f"{device_id}|"
            f"{event_ts}|"
            f"{fuel_level}|"
            f"{payload_kg}|"
            f"{fault_code}|"
            f"{gps_lat}|"
            f"{gps_lon}"
        )

        event_id = hashlib.sha256(
            event_key.encode("utf-8")
        ).hexdigest()

        rows.append(
            {
                "event_id": event_id,
                "batch_id": batch_id,
                "device_id": device_id,
                "event_timestamp": event_ts,
                "fuel_level": fuel_level,
                "payload_kg": payload_kg,
                "fault_code": fault_code,
                "gps_lat": gps_lat,
                "gps_lon": gps_lon,
            }
        )

    return rows


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--num-batches", type=int, default=20)
    parser.add_argument("--rows-per-batch", type=int, default=500)
    parser.add_argument("--duplicate-rate", type=float, default=0.2, help="fraction of batches re-emitted as replays")
    parser.add_argument("--out-dir", type=str, default="data/landing")
    args = parser.parse_args()

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    emitted_batch_ids = []
    _rows_by_batch_id = {}
    base_time = datetime.now(timezone.utc)

    for i in range(args.num_batches):
        batch_id = str(uuid.uuid4())
        rows = make_batch(batch_id, args.rows_per_batch, base_time + timedelta(minutes=i))
        _write_batch_file(out_dir, batch_id, rows)
        emitted_batch_ids.append(batch_id)
        _rows_by_batch_id[batch_id] = rows

        # simulate a replay: re-emit an already-seen batch_id with identical rows.
        # NOTE: must reuse `rows`, not regenerate them -- the whole point of a
        # replay is that the source system re-sends the exact same records
        # under the exact same batch_id. Regenerating would give the replay
        # file a different row set, so discover_batches() (which reads
        # batch_id from the JSON content, not the filename) would silently
        # merge it into the wrong batch instead of testing a true replay.
        if emitted_batch_ids and random.random() < args.duplicate_rate:
            replay_id = random.choice(emitted_batch_ids)
            replayed_rows = _rows_by_batch_id[replay_id]
            _write_batch_file(out_dir, replay_id, replayed_rows, suffix="_replay")

    print(f"Generated {args.num_batches} batches ({len(emitted_batch_ids)} unique batch_ids) in {out_dir}")


def _write_batch_file(out_dir: Path, batch_id: str, rows, suffix: str = ""):
    file_path = out_dir / f"batch_{batch_id}{suffix}.json"
    with open(file_path, "w") as f:
        for row in rows:
            f.write(json.dumps(row) + "\n")


if __name__ == "__main__":
    main()