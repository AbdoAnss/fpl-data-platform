"""Prepare verified Bronze snapshots for a local Spark job."""

import json
from datetime import UTC, date, datetime
from pathlib import Path

# Each line describes one Bronze object. Spark parses the payload separately
# so the original JSON and its object metadata travel together.
STAGED_SNAPSHOT_SCHEMA = """
    season STRING,
    slot TIMESTAMP,
    extracted_at TIMESTAMP,
    bronze_key STRING,
    source_sha256 STRING,
    source_run_id STRING,
    payload STRING,
    entity_id INT
"""


LINEAGE_COLUMNS = ("season", "slot", "extracted_at", "bronze_key", "source_sha256", "source_run_id")


def stage_snapshots(
    client, bucket: str, endpoint: str, season: str, day: date, destination: Path
) -> int:
    from infrastructure.bronze import list_objects, read_object

    prefix = snapshot_prefix(endpoint, season, day)
    count = 0
    with destination.open("w", encoding="utf-8") as output:
        for obj in list_objects(client, bucket, prefix):
            key = obj["Key"]
            raw, metadata = read_object(client, bucket, key)
            try:
                snapshot = staging_record(key, raw, metadata, endpoint, prefix)
            except (KeyError, ValueError) as exc:
                raise ValueError(f"Invalid Bronze snapshot {key}: {exc}") from exc
            output.write(json.dumps(snapshot) + "\n")
            count += 1

    if count == 0:
        raise ValueError(f"No {endpoint} snapshots found at s3://{bucket}/{prefix}")
    return count


def snapshot_prefix(endpoint: str, season: str, day: date) -> str:
    return f"bronze/{endpoint}/season={season}/date={day.isoformat()}/"


def staging_record(
    key: str,
    raw: bytes,
    metadata: dict[str, str],
    endpoint: str,
    prefix: str,
) -> dict[str, str | int]:
    identifiers = {
        "source": "fpl",
        "endpoint": endpoint,
        "status": "success",
    }
    for field, expected in identifiers.items():
        if metadata[field] != expected:
            raise ValueError(f"unexpected {field} metadata, expected {expected!r}")

    slot = datetime.fromisoformat(metadata["slot"])
    extracted_at = datetime.fromisoformat(metadata["extracted-at"])
    if slot.utcoffset() is None or extracted_at.utcoffset() is None:
        raise ValueError("slot and extracted-at need a timezone")

    slot = slot.astimezone(UTC)
    season = metadata["season"]
    recorded_prefix = snapshot_prefix(endpoint, season, slot.date())
    entity_id = None
    entity_folder = ""
    if endpoint in {"player-history", "gameweek-live"}:
        entity_id = int(metadata["entity-id"])
        if entity_id <= 0:
            raise ValueError("entity-id must be positive")
        entity_folder = f"id={entity_id}/"
    expected_key = recorded_prefix + entity_folder + slot.strftime("%H-%M-%S.json")
    if recorded_prefix != prefix or slot.microsecond != 0 or key != expected_key:
        raise ValueError("slot metadata does not match the Bronze object key")
    if not metadata["run-id"]:
        raise ValueError("empty run-id metadata")

    record: dict[str, str | int] = {
        "season": season,
        "slot": slot.isoformat(),
        "extracted_at": extracted_at.astimezone(UTC).isoformat(),
        "bronze_key": key,
        "source_sha256": metadata["sha256"],
        "source_run_id": metadata["run-id"],
        "payload": raw.decode("utf-8"),
    }
    if entity_id is not None:
        record["entity_id"] = entity_id
    return record
