"""Verify the planned Bronze objects and keep one report per Airflow run."""

import json
from datetime import UTC, datetime
from urllib.parse import quote

from botocore.exceptions import ClientError

from databricks_handoff import player_history_key, read_player_history
from spark.bronze_snapshots import snapshot_prefix


def save_coverage(s3, bucket: str, run_id: str, run_time: datetime, plan: dict,
                  requested_limit: int, states: dict, silver_run_id: int | None) -> dict:
    report = {
        "run_id": run_id,
        "season": plan["season"],
        "slot": plan.get("slot"),
        "bootstrap_key": plan.get("bootstrap_key"),
        "requested_limit": requested_limit,
        "selected_player_ids": plan.get("player_ids", []),
        "verified": [],
        "unverified": [],
        "task_states": states,
        "silver_run_id": silver_run_id,
        "recorded_at": datetime.now(UTC).isoformat(),
    }
    day = run_time.astimezone(UTC).date()
    if report["slot"]:
        slot = datetime.fromisoformat(report["slot"]).astimezone(UTC)
        day = slot.date()
        prefix = snapshot_prefix("player-history", plan["season"], day)
        for player_id in report["selected_player_ids"]:
            key = player_history_key(prefix, slot, player_id)
            entry = {"player_id": player_id, "key": key}
            try:
                _, history = read_player_history(s3, bucket, key, prefix)
            except ClientError as error:
                if error.response["Error"]["Code"] not in {"NoSuchKey", "404", "NotFound"}:
                    raise
                report["unverified"].append({**entry, "reason": "object missing"})
            except (KeyError, ValueError) as error:
                report["unverified"].append({**entry, "reason": str(error)})
            else:
                has_appearance = any(
                    isinstance(row, dict) and type(row.get("minutes")) is int and row["minutes"] > 0
                    for row in history
                )
                report["verified"].append({**entry, "has_appearance": has_appearance})

    report["selected_count"] = len(report["selected_player_ids"])
    report["verified_count"] = len(report["verified"])
    report["players_with_appearances"] = sum(entry["has_appearance"] for entry in report["verified"])
    complete = (
        states.get("capture_histories") == "success"
        and report["selected_count"] == requested_limit
        and report["verified_count"] == requested_limit
    )
    report["silver_published"] = states.get("publish_performances") == "success" and silver_run_id is not None
    report["status"] = "failed"
    if complete and report["silver_published"]:
        report["status"] = "published"
    elif complete and states.get("publish_performances") == "skipped":
        report["status"] = "bronze_only"

    key = f"audit/player-history/season={plan['season']}/date={day}/{quote(run_id, safe='')}.json"
    s3.put_object(
        Bucket=bucket, Key=key, Body=(json.dumps(report, indent=2) + "\n").encode(),
        ContentType="application/json",
    )
    return {**report, "report_key": key}
